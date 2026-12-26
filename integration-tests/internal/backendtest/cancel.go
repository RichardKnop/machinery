// Package backendtest has tests which are the same for several result backends
package backendtest

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2/backends/iface"
	"github.com/RichardKnop/machinery/v2/tasks"
)

// Cancel tests a backend which implements iface.TaskCanceller
func Cancel(t *testing.T, backend iface.Backend) {
	t.Helper()

	canceller, ok := backend.(iface.TaskCanceller)
	require.True(t, ok)

	newTask := func() *tasks.Signature {
		return &tasks.Signature{UUID: "cancel_" + uuid.NewString(), Name: "task"}
	}
	results := []*tasks.TaskResult{{Type: "string", Value: "result"}}

	for name, tc := range map[string]struct {
		set      func(*tasks.Signature) error
		expected string
	}{
		"pending":  {func(*tasks.Signature) error { return nil }, tasks.StateRevoked},
		"retry":    {backend.SetStateRetry, tasks.StateRevoked},
		"received": {backend.SetStateReceived, tasks.StateReceived},
		"started":  {backend.SetStateStarted, tasks.StateStarted},
		"success":  {func(s *tasks.Signature) error { return backend.SetStateSuccess(s, results) }, tasks.StateSuccess},
		"failure":  {func(s *tasks.Signature) error { return backend.SetStateFailure(s, "failed") }, tasks.StateFailure},
	} {
		t.Run(name, func(t *testing.T) {
			signature := newTask()
			require.NoError(t, backend.SetStatePending(signature))
			require.NoError(t, tc.set(signature))
			before, err := backend.GetState(signature.UUID)
			require.NoError(t, err)

			for range 2 { // it can be repeated
				require.NoError(t, canceller.CancelTask(signature.UUID, time.Minute))
				state, err := backend.GetState(signature.UUID)
				require.NoError(t, err)
				before.State = tc.expected
				assert.Equal(t, before, state, "Only the state can change")
			}
		})
	}

	t.Run("states set by workers do not remove it", func(t *testing.T) {
		signature, other := newTask(), newTask()
		require.NoError(t, canceller.CancelTask(signature.UUID, time.Minute), "The task does not exist yet")
		for _, set := range []func(*tasks.Signature) error{
			backend.SetStatePending, backend.SetStateReceived, backend.SetStateStarted, backend.SetStateRetry, canceller.SetStateRevoked,
		} {
			require.NoError(t, set(signature))
			cancelled, err := canceller.CancelledTasks(other.UUID, signature.UUID)
			require.NoError(t, err)
			assert.Equal(t, []string{signature.UUID}, cancelled)
		}
		state, err := backend.GetState(signature.UUID)
		require.NoError(t, err)
		assert.True(t, state.IsRevoked())
		assert.Equal(t, "task", state.TaskName)

		cancelled, err := canceller.CancelledTasks()
		require.NoError(t, err)
		assert.Empty(t, cancelled)
	})

	t.Run("expires", func(t *testing.T) {
		signature := newTask()
		require.NoError(t, canceller.CancelTask(signature.UUID, time.Second))
		assert.Eventually(t, func() bool {
			cancelled, err := canceller.CancelledTasks(signature.UUID)
			return assert.NoError(t, err) && len(cancelled) == 0
		}, 10*time.Second, 50*time.Millisecond)
	})

	// Workers can change the state at the same time, which must not be undone
	t.Run("concurrent", func(t *testing.T) {
		for range 200 {
			signature := newTask()
			require.NoError(t, backend.SetStatePending(signature))
			cancelled := make(chan error, 1)
			go func() { cancelled <- canceller.CancelTask(signature.UUID, time.Minute) }()
			require.NoError(t, backend.SetStateSuccess(signature, results))
			require.NoError(t, <-cancelled)
			state, err := backend.GetState(signature.UUID)
			require.NoError(t, err)
			require.Equal(t, tasks.StateSuccess, state.State)
		}
	})
}
