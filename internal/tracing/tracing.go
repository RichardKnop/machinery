// Package tracing creates OpenTelemetry spans for sending and running tasks. It uses the global
// tracer provider and propagator, which do nothing unless the application sets them.
package tracing

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/RichardKnop/machinery/v2/tasks"
)

const tracerName = "github.com/RichardKnop/machinery/v2"

// Workflows, used as an attribute of spans
var (
	WorkflowGroup = attribute.String("machinery.workflow", "group")
	WorkflowChord = attribute.String("machinery.workflow", "chord")
	WorkflowChain = attribute.String("machinery.workflow", "chain")
)

func start(ctx context.Context, name string, kind trace.SpanKind, attributes []attribute.KeyValue) (context.Context, trace.Span) {
	return otel.Tracer(tracerName).Start(ctx, name,
		trace.WithSpanKind(kind),
		trace.WithAttributes(attribute.String("component", "machinery")),
		trace.WithAttributes(attributes...),
	)
}

// StartProducer starts a span for sending tasks
func StartProducer(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	return start(ctx, name, trace.SpanKindProducer, attributes)
}

// StartConsumer starts a span for running a task. It belongs to the trace which sent the task.
func StartConsumer(ctx context.Context, signature *tasks.Signature) (context.Context, trace.Span) {
	if signature.Headers != nil {
		ctx = otel.GetTextMapPropagator().Extract(ctx, signature.Headers)
	}
	return start(ctx, signature.Name, trace.SpanKindConsumer, signatureAttributes(signature))
}

// End ends a span, which is marked as failed if there is an error
func End(span trace.Span, err error) {
	if err != nil {
		Fail(span, err)
	}
	span.End()
}

// Fail marks a span as failed
func Fail(span trace.Span, err error) {
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}

// Inject adds the trace and baggage of the context to the headers of tasks
func Inject(ctx context.Context, signatures ...*tasks.Signature) {
	for _, signature := range signatures {
		if signature.Headers == nil {
			signature.Headers = make(tasks.Headers)
		}
		otel.GetTextMapPropagator().Inject(ctx, signature.Headers)
	}
}

func signatureAttributes(signature *tasks.Signature) []attribute.KeyValue {
	attributes := []attribute.KeyValue{
		attribute.String("signature.name", signature.Name),
		attribute.String("signature.uuid", signature.UUID),
	}
	if signature.GroupUUID != "" {
		attributes = append(attributes, attribute.String("signature.group.uuid", signature.GroupUUID))
	}
	if signature.ChordCallback != nil {
		attributes = append(attributes,
			attribute.String("signature.chord.callback.uuid", signature.ChordCallback.UUID),
			attribute.String("signature.chord.callback.name", signature.ChordCallback.Name),
		)
	}
	return attributes
}

// SetSignature describes a task which is sent
func SetSignature(span trace.Span, signature *tasks.Signature) {
	span.SetAttributes(signatureAttributes(signature)...)
}

// SetGroup describes a group which is sent
func SetGroup(span trace.Span, group *tasks.Group, sendConcurrency int) {
	span.SetAttributes(
		attribute.String("group.uuid", group.GroupUUID),
		attribute.Int("group.tasks.length", len(group.Tasks)),
		attribute.Int("group.concurrency", sendConcurrency),
		attribute.StringSlice("group.tasks", group.GetUUIDs()),
	)
}
