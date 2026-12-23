package tasks_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/propagation"

	"github.com/RichardKnop/machinery/v2/tasks"
)

var _ propagation.TextMapCarrier = tasks.Headers{}

func TestHeaders(t *testing.T) {
	t.Parallel()

	headers := tasks.Headers{"number": 1}
	headers.Set("text", "value")

	assert.Equal(t, "value", headers.Get("text"))
	assert.Empty(t, headers.Get("number"))
	assert.Empty(t, headers.Get("missing"))
	assert.ElementsMatch(t, []string{"number", "text"}, headers.Keys())
}
