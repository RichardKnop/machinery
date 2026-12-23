package result_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2/backends/eager"
	"github.com/RichardKnop/machinery/v2/backends/iface"
	"github.com/RichardKnop/machinery/v2/backends/result"
	"github.com/RichardKnop/machinery/v2/tasks"
)

const (
	timeout = 50 * time.Millisecond
	sleep   = time.Millisecond
)

// getter is implemented by the results of tasks, chains and chords
type getter interface {
	Get(sleepDuration time.Duration) ([]reflect.Value, error)
	GetWithTimeout(timeoutDuration, sleepDuration time.Duration) ([]reflect.Value, error)
}

func TestGet(t *testing.T) {
	t.Parallel()

	first, second, last := &tasks.Signature{UUID: "first"}, &tasks.Signature{UUID: "second"}, &tasks.Signature{UUID: "last"}
	all := []*tasks.Signature{first, second, last}

	newResults := map[string]func(iface.Backend) getter{
		"task":  func(b iface.Backend) getter { return result.NewAsyncResult(last, b) },
		"chain": func(b iface.Backend) getter { return result.NewChainAsyncResult(all, b) },
		"chord": func(b iface.Backend) getter {
			return result.NewChordAsyncResult([]*tasks.Signature{first, second}, last, b)
		},
	}

	for name, newResult := range newResults {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			newBackend := func(t *testing.T) iface.Backend {
				backend := eager.New()
				for _, signature := range all {
					require.NoError(t, backend.SetStatePending(signature))
				}
				return backend
			}
			succeed := func(t *testing.T, backend iface.Backend, signatures ...*tasks.Signature) {
				for _, signature := range signatures {
					require.NoError(t, backend.SetStateSuccess(signature, []*tasks.TaskResult{{Type: "string", Value: signature.UUID}}))
				}
			}
			assertResult := func(t *testing.T, values []reflect.Value, err error) {
				if assert.NoError(t, err) && assert.Len(t, values, 1) {
					assert.Equal(t, "last", values[0].Interface())
				}
			}

			t.Run("success", func(t *testing.T) {
				backend := newBackend(t)
				succeed(t, backend, all...)

				values, err := newResult(backend).Get(sleep)
				assertResult(t, values, err)
				values, err = newResult(backend).GetWithTimeout(time.Minute, sleep)
				assertResult(t, values, err)
			})

			t.Run("waits", func(t *testing.T) {
				backend := newBackend(t)
				succeed(t, backend, first, second)
				time.AfterFunc(20*time.Millisecond, func() {
					_ = backend.SetStateSuccess(last, []*tasks.TaskResult{{Type: "string", Value: "last"}})
				})

				values, err := newResult(backend).GetWithTimeout(time.Minute, sleep)
				assertResult(t, values, err)
			})

			t.Run("last task failed", func(t *testing.T) {
				backend := newBackend(t)
				succeed(t, backend, first, second)
				require.NoError(t, backend.SetStateFailure(last, "last failed"))

				_, err := newResult(backend).Get(sleep)
				assert.EqualError(t, err, "last failed")
				_, err = newResult(backend).GetWithTimeout(time.Minute, sleep)
				assert.EqualError(t, err, "last failed")
			})

			t.Run("earlier task failed", func(t *testing.T) {
				if name == "task" {
					t.Skip("There is only one task")
				}
				backend := newBackend(t)
				succeed(t, backend, first)
				require.NoError(t, backend.SetStateFailure(second, "second failed"))

				_, err := newResult(backend).Get(sleep)
				assert.EqualError(t, err, "second failed")
				_, err = newResult(backend).GetWithTimeout(time.Minute, sleep)
				assert.EqualError(t, err, "second failed")
			})

			t.Run("timeout", func(t *testing.T) {
				_, err := newResult(newBackend(t)).GetWithTimeout(timeout, sleep)
				assert.Equal(t, result.ErrTimeoutReached, err)
			})

			t.Run("no backend", func(t *testing.T) {
				_, err := newResult(nil).Get(sleep)
				assert.Equal(t, result.ErrBackendNotConfigured, err)
				_, err = newResult(nil).GetWithTimeout(timeout, sleep)
				assert.Equal(t, result.ErrBackendNotConfigured, err)
			})
		})
	}
}
