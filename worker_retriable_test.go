package machinery_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

type rateLimitError struct{ wait time.Duration }

func (e *rateLimitError) Error() string          { return "rate limit" }
func (e *rateLimitError) RetryIn() time.Duration { return e.wait }

func TestRetriableErrors(t *testing.T) {
	t.Parallel()

	for name, task := range map[string]interface{}{
		"ErrRetryTaskLater":         func() error { return tasks.NewErrRetryTaskLater("later", time.Hour) },
		"wrapped ErrRetryTaskLater": func() error { return fmt.Errorf("failed: %w", tasks.NewErrRetryTaskLater("later", time.Hour)) },
		"custom error":              func() error { return &rateLimitError{time.Hour} },
		"wrapped custom error":      func() error { return fmt.Errorf("failed: %w", &rateLimitError{time.Hour}) },
		"custom return type":        func() *rateLimitError { return &rateLimitError{time.Hour} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			broker := new(publishRecorder)
			server := machinery.NewServer(&config.Config{}, broker, eagerbackend.New(), eagerlock.New())
			require.NoError(t, server.RegisterTask("task", task))
			start := time.Now()
			require.NoError(t, server.NewWorker("worker", 1).Process(&tasks.Signature{UUID: "task", Name: "task"}))

			require.Len(t, broker.published, 1, "The task was not retried")
			assert.WithinDuration(t, start.Add(time.Hour), *broker.published[0].ETA, 5*time.Second)
			state, err := server.GetBackend().GetState("task")
			require.NoError(t, err)
			assert.Equal(t, tasks.StatePending, state.State)
		})
	}
}
