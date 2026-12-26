package machinery_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	backendsiface "github.com/RichardKnop/machinery/v2/backends/iface"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// failingBackend fails to save one of the states
type failingBackend struct {
	backendsiface.Backend
	state string
}

func (b *failingBackend) fail(state string) error {
	if b.state == state {
		return errUnavailable
	}
	return nil
}

func (b *failingBackend) SetStatePending(*tasks.Signature) error  { return b.fail(tasks.StatePending) }
func (b *failingBackend) SetStateReceived(*tasks.Signature) error { return b.fail(tasks.StateReceived) }
func (b *failingBackend) SetStateStarted(*tasks.Signature) error  { return b.fail(tasks.StateStarted) }
func (b *failingBackend) SetStateRetry(*tasks.Signature) error    { return b.fail(tasks.StateRetry) }
func (b *failingBackend) SetStateSuccess(*tasks.Signature, []*tasks.TaskResult) error {
	return b.fail(tasks.StateSuccess)
}
func (b *failingBackend) SetStateFailure(*tasks.Signature, string) error {
	return b.fail(tasks.StateFailure)
}

func TestProcessRequeuesTasks(t *testing.T) {
	t.Parallel()

	const (
		succeeds = "succeeds"
		fails    = "fails"
		later    = "later"
	)
	for name, tc := range map[string]struct {
		task       string
		retryCount int
		args       []tasks.Arg
		state      string // which cannot be saved
		runs       int
		requeue    bool
		err        string
	}{
		"received":        {task: succeeds, state: tasks.StateReceived, requeue: true, err: "Set state to 'received' for task id returned error: unavailable"},
		"started":         {task: succeeds, state: tasks.StateStarted, requeue: true, err: "Set state to 'started' for task id returned error: unavailable"},
		"retry":           {task: fails, retryCount: 1, state: tasks.StateRetry, runs: 1, requeue: true, err: "Set state to 'retry' for task id returned error: unavailable"},
		"send retry":      {task: fails, retryCount: 1, state: tasks.StatePending, runs: 1, requeue: true, err: "Set state pending error: unavailable"},
		"retry later":     {task: later, state: tasks.StateRetry, runs: 1, requeue: true, err: "Set state to 'retry' for task id returned error: unavailable"},
		"send later":      {task: later, state: tasks.StatePending, runs: 1, requeue: true, err: "Set state pending error: unavailable"},
		"success":         {task: succeeds, state: tasks.StateSuccess, runs: 1, err: "Set state to 'success' for task id returned error: unavailable"},
		"failure":         {task: fails, state: tasks.StateFailure, runs: 1, err: "Set state to 'failure' for task id returned error: unavailable"},
		"wrong arguments": {task: succeeds, args: []tasks.Arg{{Type: "unknown"}}, err: "Reflect task args error: unknown is not one of supported types"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			backend := &failingBackend{Backend: eagerbackend.New(), state: tc.state}
			server := machinery.NewServer(&config.Config{}, new(publishRecorder), backend, eagerlock.New())
			runs := 0
			for name, err := range map[string]error{
				succeeds: nil,
				fails:    errors.New("failed"),
				later:    tasks.NewErrRetryTaskLater("later", 0),
			} {
				require.NoError(t, server.RegisterTask(name, func() error {
					runs++
					return err
				}))
			}

			err := server.NewWorker("worker", 1).Process(&tasks.Signature{UUID: "id", Name: tc.task, Args: tc.args, RetryCount: tc.retryCount})
			assert.EqualError(t, err, tc.err)
			assert.Equal(t, tc.requeue, errs.IsRequeueTask(err))
			if tc.state != "" {
				assert.ErrorIs(t, err, errUnavailable)
			}
			assert.Equal(t, tc.runs, runs)
		})
	}
}
