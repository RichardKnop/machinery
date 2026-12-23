package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	nullbackend "github.com/RichardKnop/machinery/v2/backends/null"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// TestTraceContinuesInWorker checks that the trace is sent with the message, also if it is delayed.
// It is not parallel, as it changes global settings.
func TestTraceContinuesInWorker(t *testing.T) {
	provider, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	defer otel.SetTracerProvider(provider)
	defer otel.SetTextMapPropagator(propagator)
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.TraceContext{})

	amqpURL, redisAddr := testenv.RabbitMQ(t), testenv.Redis(t)
	for name, newBroker := range map[string]func(*config.Config) brokersiface.Broker{
		"amqp":  amqpbroker.New,
		"redis": func(cnf *config.Config) brokersiface.Broker { return redisbroker.NewGR(cnf, []string{redisAddr}, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			id := "tracing_" + uuid.NewString()
			cnf := &config.Config{
				Broker: amqpURL, DefaultQueue: id, NoUnixSignals: true,
				AMQP:  &config.AMQPConfig{Exchange: id, ExchangeType: "direct", BindingKey: id, PrefetchCount: 1},
				Redis: &config.RedisConfig{DelayedTasksKey: id + "_delayed"},
			}
			server := machinery.NewServer(cnf, newBroker(cnf), nullbackend.New(), eagerlock.New())
			ran := make(chan trace.SpanContext, 10)
			require.NoError(t, server.RegisterTask("task", func(ctx context.Context) error {
				ran <- trace.SpanContextFromContext(ctx)
				return nil
			}))
			worker := server.NewWorker("worker", 1)
			stopped := make(chan error, 1)
			worker.LaunchAsync(stopped)
			defer func() {
				worker.Quit()
				<-stopped
			}()

			eta := time.Now().UTC().Add(time.Second)
			for _, signature := range []*tasks.Signature{{Name: "task"}, {Name: "task", ETA: &eta}} {
				ctx, root := otel.Tracer("test").Start(context.Background(), "root")
				_, err := server.SendTaskWithContext(ctx, signature)
				root.End()
				require.NoError(t, err)
				select {
				case span := <-ran:
					assert.Equal(t, root.SpanContext().TraceID(), span.TraceID())
				case <-time.After(20 * time.Second):
					t.Fatal("The task was not run")
				}
			}
		})
	}
}
