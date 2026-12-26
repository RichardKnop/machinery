package redis

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLeaseKeyPrefix(t *testing.T) {
	t.Parallel()

	for queue, expected := range map[string]string{
		"tasks":       "{tasks}",
		"{app}tasks":  "{app}tasks",
		"a{app}tasks": "a{app}tasks",
	} {
		assert.Equal(t, expected, leaseKeyPrefix(queue))
	}
}

func receiveTask(t *testing.T, lease *workerLease, task string, during func()) {
	t.Helper()

	received, err := lease.receive(func(_, _ string) ([]byte, error) {
		if during != nil {
			during()
		}
		return []byte(task), nil
	})
	require.NoError(t, err)
	require.Equal(t, task, string(received))
}

func newTestLease(eval evalFunc) *workerLease {
	return newWorkerLease(eval, nil, "queue", time.Minute)
}

func evalOne(string, []string, ...any) (int64, error) { return 1, nil }

func TestLeaseFindUnknown(t *testing.T) {
	t.Parallel()

	t.Run("reply on its way", func(t *testing.T) {
		t.Parallel()

		lease := newTestLease(evalOne)
		receiveTask(t, lease, "task", func() {
			for range 3 {
				assert.Empty(t, lease.findUnknown([]string{"task"}))
			}
		})
		for range 3 {
			assert.Empty(t, lease.findUnknown([]string{"task"}), "The task is running")
		}
	})

	t.Run("reply lost", func(t *testing.T) {
		t.Parallel()

		lease := newTestLease(evalOne)
		_, err := lease.receive(func(_, _ string) ([]byte, error) {
			assert.Empty(t, lease.findUnknown([]string{"task"}))
			return nil, errors.New("connection lost")
		})
		require.Error(t, err)
		receiveTask(t, lease, "other", func() {
			assert.Equal(t, []string{"task"}, lease.findUnknown([]string{"task"}))
		})
	})

	t.Run("same task twice", func(t *testing.T) {
		t.Parallel()

		lease := newTestLease(evalOne)
		receiveTask(t, lease, "task", nil)
		assert.Empty(t, lease.findUnknown([]string{"task", "task"}))
		assert.Equal(t, []string{"task"}, lease.findUnknown([]string{"task", "task"}))
	})

	t.Run("finished", func(t *testing.T) {
		t.Parallel()

		lease := newTestLease(evalOne)
		receiveTask(t, lease, "task", nil)
		lease.finish("task")
		assert.Empty(t, lease.known)
	})
}

// A finished task must not run again because Redis was not available for a moment
func TestLeaseFinishDuringOutage(t *testing.T) {
	t.Parallel()

	down := false
	var removed []any
	lease := newTestLease(func(script string, _ []string, args ...any) (int64, error) {
		if down {
			return 0, errors.New("unavailable")
		}
		if script == finishScript {
			removed = append(removed, args...)
		}
		return 1, nil
	})
	receiveTask(t, lease, "a", nil)
	receiveTask(t, lease, "b", nil)

	down = true
	lease.finish("a")
	lease.finish("b")
	require.Error(t, lease.removeFinished())
	for range 3 {
		assert.Empty(t, lease.findUnknown([]string{"a", "b"}))
	}

	down = false
	require.NoError(t, lease.removeFinished())
	assert.Equal(t, []any{"a", "b"}, removed)
	assert.Empty(t, lease.known)
	assert.Empty(t, lease.finished)
}

func TestLeaseReceiveAfterExpiry(t *testing.T) {
	t.Parallel()

	renewed := errors.New("renewed")
	lease := newTestLease(func(string, []string, ...any) (int64, error) { return 0, renewed })
	move := func(_, _ string) ([]byte, error) { return nil, nil }

	_, err := lease.receive(move)
	assert.ErrorIs(t, err, renewed, "Tasks must not be received without a lease")

	lease.renewed = time.Now()
	_, err = lease.receive(move)
	assert.NoError(t, err)
}

func TestCountRecovery(t *testing.T) {
	t.Parallel()

	for task, expected := range map[string]string{
		`{"Name":"task"}`:                `{"Name":"task","Recoveries":1}`,
		`{"Name":"task","Recoveries":2}`: `{"Name":"task","Recoveries":3}`,
		// Large numbers and unknown fields must not change
		`{"Args":[{"Value":9223372036854775807}],"New":{"a":[1.50]}}`: `{"Args":[{"Value":9223372036854775807}],"New":{"a":[1.50]},"Recoveries":1}`,
		`not JSON`:             `not JSON`,
		`null`:                 `null`,
		`{"Recoveries":"one"}`: `{"Recoveries":"one"}`,
	} {
		assert.Equal(t, expected, countRecovery(task))
	}
}
