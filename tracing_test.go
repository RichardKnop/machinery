package machinery_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	eagerbroker "github.com/RichardKnop/machinery/v2/brokers/eager"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// recordSpans must not be used by parallel tests, as it changes global settings
func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()

	provider, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(provider)
		otel.SetTextMapPropagator(propagator)
	})
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	return recorder
}

func newTracedServer(t *testing.T) *machinery.Server {
	t.Helper()

	broker := eagerbroker.New()
	server := machinery.NewServer(&config.Config{}, broker, eagerbackend.New(), eagerlock.New())
	worker := server.NewWorker("worker", 1)
	worker.SetErrorHandler(func(error) {})
	broker.(eagerbroker.Mode).AssignWorker(worker)

	failures := map[string]int{}
	require.NoError(t, server.RegisterTasks(map[string]interface{}{
		"ok":       func() error { return nil },
		"callback": func(...string) error { return nil },
		"fail":     func() error { return errors.New("some error") },
		"panic":    func() error { panic("some panic") },
		"fail once": func() error {
			failures["once"]++
			if failures["once"] == 1 {
				return errors.New("some error")
			}
			return nil
		},
		"later": func() error {
			failures["later"]++
			if failures["later"] == 1 {
				return tasks.NewErrRetryTaskLater("not ready", time.Millisecond)
			}
			return nil
		},
	}))
	return server
}

// paths returns the names of the ancestors of each span, after checking that all are in one trace
func paths(t *testing.T, spans []sdktrace.ReadOnlySpan) []string {
	t.Helper()

	byID := make(map[trace.SpanID]sdktrace.ReadOnlySpan)
	for _, span := range spans {
		byID[span.SpanContext().SpanID()] = span
		assert.Equal(t, spans[0].SpanContext().TraceID(), span.SpanContext().TraceID(), "%s is in another trace", span.Name())
	}
	var all []string
	for _, span := range spans {
		path := span.Name()
		for parent, ok := byID[span.Parent().SpanID()]; ok; parent, ok = byID[parent.Parent().SpanID()] {
			path = parent.Name() + " > " + path
		}
		all = append(all, path)
	}
	return all
}

func TestTracesOfWorkflows(t *testing.T) {
	for name, tc := range map[string]struct {
		send     func(context.Context, *machinery.Server) error
		expected []string
	}{
		"task": {
			func(ctx context.Context, s *machinery.Server) error {
				_, err := s.SendTaskWithContext(ctx, &tasks.Signature{Name: "ok"})
				return err
			},
			[]string{"SendTask", "SendTask > ok"},
		},
		"retry": {
			func(ctx context.Context, s *machinery.Server) error {
				_, err := s.SendTaskWithContext(ctx, &tasks.Signature{Name: "fail once", RetryCount: 1})
				return err
			},
			[]string{"SendTask", "SendTask > fail once", "SendTask > fail once > SendTask", "SendTask > fail once > SendTask > fail once"},
		},
		"error callback": {
			func(ctx context.Context, s *machinery.Server) error {
				_, err := s.SendTaskWithContext(ctx, &tasks.Signature{Name: "fail", OnError: []*tasks.Signature{{Name: "callback"}}})
				return err
			},
			[]string{"SendTask", "SendTask > fail", "SendTask > fail > SendTask", "SendTask > fail > SendTask > callback"},
		},
		"chain": {
			func(ctx context.Context, s *machinery.Server) error {
				chain, err := tasks.NewChain(&tasks.Signature{Name: "ok"}, &tasks.Signature{Name: "callback"})
				if err != nil {
					return err
				}
				_, err = s.SendChainWithContext(ctx, chain)
				return err
			},
			[]string{
				"SendChain", "SendChain > SendTask", "SendChain > SendTask > ok", "SendChain > SendTask > ok > SendTask",
				"SendChain > SendTask > ok > SendTask > callback",
			},
		},
		"chord": {
			func(ctx context.Context, s *machinery.Server) error {
				group, err := tasks.NewGroup(&tasks.Signature{Name: "ok"})
				if err != nil {
					return err
				}
				chord, err := tasks.NewChord(group, &tasks.Signature{Name: "callback"})
				if err != nil {
					return err
				}
				_, err = s.SendChordWithContext(ctx, chord, 0)
				return err
			},
			[]string{
				"SendChord", "SendChord > SendGroup", "SendChord > SendGroup > ok", "SendChord > SendGroup > ok > SendTask",
				"SendChord > SendGroup > ok > SendTask > callback",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := recordSpans(t)
			ctx, root := otel.Tracer("test").Start(context.Background(), "root")
			require.NoError(t, tc.send(ctx, newTracedServer(t)))
			root.End()

			expected := []string{"root"}
			for _, path := range tc.expected {
				expected = append(expected, "root > "+path)
			}
			assert.ElementsMatch(t, expected, paths(t, recorder.Ended()))
			assert.Len(t, recorder.Started(), len(expected), "All spans have to end")
		})
	}
}

func TestSpanStatus(t *testing.T) {
	for name, tc := range map[string]struct {
		signature *tasks.Signature
		expected  []codes.Code // of each run
		message   string
		events    []string // of the first run
	}{
		"success":           {&tasks.Signature{Name: "ok"}, []codes.Code{codes.Unset}, "", nil},
		"failure":           {&tasks.Signature{Name: "fail"}, []codes.Code{codes.Error}, "some error", []string{"exception"}},
		"retry":             {&tasks.Signature{Name: "fail once", RetryCount: 1}, []codes.Code{codes.Unset, codes.Error}, "some error", []string{"exception"}},
		"retry later":       {&tasks.Signature{Name: "later"}, []codes.Code{codes.Unset, codes.Unset}, "", []string{"exception"}},
		"panic":             {&tasks.Signature{Name: "panic"}, []codes.Code{codes.Error}, "some panic", []string{"panic", "exception"}},
		"invalid arguments": {&tasks.Signature{Name: "ok", Args: []tasks.Arg{{Type: "invalid"}}}, []codes.Code{codes.Error}, "", nil},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := recordSpans(t)
			_, _ = newTracedServer(t).SendTask(tc.signature)

			var runs []sdktrace.ReadOnlySpan // the first run ends last, as the eager broker runs retries inside of it
			for _, span := range recorder.Ended() {
				if span.SpanKind() == trace.SpanKindConsumer {
					runs = append(runs, span)
				}
			}
			require.Len(t, runs, len(tc.expected))
			for i, code := range tc.expected {
				assert.Equal(t, code, runs[i].Status().Code)
			}
			first := runs[len(runs)-1]
			if tc.message != "" {
				assert.Equal(t, tc.message, first.Status().Description)
			}
			if tc.events != nil {
				var events []string
				for _, event := range first.Events() {
					events = append(events, event.Name)
				}
				assert.Equal(t, tc.events, events)
			}
		})
	}
}

func TestTraceContextOfTasks(t *testing.T) {
	recorder := recordSpans(t)
	server := newTracedServer(t)
	var span trace.SpanContext
	var batch string
	require.NoError(t, server.RegisterTask("context", func(ctx context.Context) error {
		span = trace.SpanContextFromContext(ctx)
		batch = baggage.FromContext(ctx).Member("batch.id").Value()
		assert.Equal(t, "context", tasks.SignatureFromContext(ctx).Name)
		return nil
	}))

	member, err := baggage.NewMember("batch.id", "123")
	require.NoError(t, err)
	bag, err := baggage.New(member)
	require.NoError(t, err)
	_, err = server.SendTaskWithContext(baggage.ContextWithBaggage(context.Background(), bag), &tasks.Signature{Name: "context"})
	require.NoError(t, err)

	assert.Equal(t, "123", batch)
	assert.Equal(t, recorder.Ended()[0].SpanContext(), span)
}

func TestTracingIsOptional(t *testing.T) {
	recordSpans(t) // restores the settings
	otel.SetTracerProvider(noop.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())

	signature := &tasks.Signature{Name: "ok"}
	_, err := newTracedServer(t).SendTask(signature)
	require.NoError(t, err)
	assert.Empty(t, signature.Headers)
}
