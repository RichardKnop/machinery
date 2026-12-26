package machinery_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/backends/null"
	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	backendsiface "github.com/RichardKnop/machinery/v2/backends/iface"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// cancelRecorder records how tasks are cancelled. Reading them, or changing their state, can fail.
type cancelRecorder struct {
	*eagerbackend.Backend
	uuids                []string
	expiresIn            time.Duration
	failRead, failRevoke bool
}

func (b *cancelRecorder) CancelTask(taskUUID string, expiresIn time.Duration) error {
	b.uuids = append(b.uuids, taskUUID)
	b.expiresIn = expiresIn
	if taskUUID == "unavailable" {
		return errUnavailable
	}
	return b.Backend.CancelTask(taskUUID, expiresIn)
}

func (b *cancelRecorder) CancelledTasks(taskUUIDs ...string) ([]string, error) {
	if b.failRead {
		return nil, errUnavailable
	}
	return b.Backend.CancelledTasks(taskUUIDs...)
}

func (b *cancelRecorder) SetStateRevoked(signature *tasks.Signature) error {
	if b.failRevoke {
		return errUnavailable
	}
	return b.Backend.SetStateRevoked(signature)
}

func newCancelServer(cnf *config.Config) (*machinery.Server, *cancelRecorder, *publishRecorder) {
	backend := &cancelRecorder{Backend: eagerbackend.New().(*eagerbackend.Backend)}
	broker := new(publishRecorder)
	return machinery.NewServer(cnf, broker, backend, eagerlock.New()), backend, broker
}

func TestCancelTask(t *testing.T) {
	t.Parallel()

	server, backend, _ := newCancelServer(&config.Config{TaskCancellation: true})
	require.NoError(t, server.CancelTask("a"))
	assert.Equal(t, 7*24*time.Hour, backend.expiresIn)

	server, backend, _ = newCancelServer(&config.Config{TaskCancellation: true, CancellationsExpireIn: 60})
	require.NoError(t, server.CancelTask("a"))
	assert.Equal(t, time.Minute, backend.expiresIn)
	assert.Error(t, server.CancelTask(""))
	assert.Equal(t, []string{"a"}, backend.uuids)
}

func TestCancelTaskErrors(t *testing.T) {
	t.Parallel()

	server, backend, _ := newCancelServer(&config.Config{})
	assert.ErrorIs(t, server.CancelTask("a"), machinery.ErrCancellationDisabled)
	assert.Empty(t, backend.uuids)

	server = machinery.NewServer(&config.Config{TaskCancellation: true}, new(publishRecorder), null.New(), eagerlock.New())
	assert.ErrorIs(t, server.CancelTask("a"), machinery.ErrCancellationNotSupported)
}

func TestCancelWorkflows(t *testing.T) {
	t.Parallel()

	newSignatures := func() []*tasks.Signature {
		return []*tasks.Signature{{UUID: "a"}, {UUID: "unavailable"}, {UUID: "c"}}
	}
	for name, tc := range map[string]struct {
		cancel   func(*testing.T, *machinery.Server) error
		expected []string
	}{
		"group": {func(t *testing.T, server *machinery.Server) error {
			group, err := tasks.NewGroup(newSignatures()...)
			require.NoError(t, err)
			return server.CancelGroup(group)
		}, []string{"a", "unavailable", "c"}},
		"chain": {func(t *testing.T, server *machinery.Server) error {
			chain, err := tasks.NewChain(newSignatures()...)
			require.NoError(t, err)
			return server.CancelChain(chain)
		}, []string{"c", "unavailable", "a"}},
		"chord": {func(t *testing.T, server *machinery.Server) error {
			group, err := tasks.NewGroup(newSignatures()...)
			require.NoError(t, err)
			chord, err := tasks.NewChord(group, &tasks.Signature{UUID: "callback"})
			require.NoError(t, err)
			return server.CancelChord(chord)
		}, []string{"callback", "a", "unavailable", "c"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server, backend, _ := newCancelServer(&config.Config{TaskCancellation: true})
			assert.ErrorIs(t, tc.cancel(t, server), errUnavailable)
			assert.Equal(t, tc.expected, backend.uuids, "The others have to be cancelled too")
		})
	}
}

func TestProcessCancelledTask(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		disabled, failRead, failRevoke bool
		runs, requeue                  bool
		state                          string
	}{
		"cancelled":               {state: tasks.StateRevoked},
		"disabled":                {disabled: true, runs: true, state: tasks.StateSuccess},
		"cannot check":            {failRead: true, requeue: true, state: tasks.StateReceived},
		"cannot change the state": {failRevoke: true, requeue: true, state: tasks.StateReceived},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server, backend, broker := newCancelServer(&config.Config{TaskCancellation: !tc.disabled})
			ran := false
			require.NoError(t, server.RegisterTask("task", func() error {
				ran = true
				return nil
			}))
			worker := server.NewWorker("worker", 1)
			worker.SetErrorHandler(func(err error) { t.Errorf("Error handler called: %v", err) })
			signature := &tasks.Signature{UUID: "id", Name: "task", RetryCount: 3}
			if !tc.disabled {
				signature.OnSuccess = []*tasks.Signature{{Name: "success"}}
				signature.OnError = []*tasks.Signature{{Name: "error"}}
			}
			require.NoError(t, backend.CancelTask("id", time.Hour))
			backend.failRead, backend.failRevoke = tc.failRead, tc.failRevoke

			err := worker.Process(signature)
			if tc.requeue {
				assert.ErrorIs(t, err, errUnavailable)
				assert.True(t, errs.IsRequeueTask(err))
			} else {
				assert.NoError(t, err)
			}
			assert.Equal(t, tc.runs, ran)
			assert.Empty(t, broker.published, "No callbacks must be sent")
			state, err := backend.GetState("id")
			require.NoError(t, err)
			assert.Equal(t, tc.state, state.State)
		})
	}
}

// The state must not show that a task is cancelled if it runs
func TestCancelWhileReceiving(t *testing.T) {
	t.Parallel()

	backend := &cancelOnReceived{Backend: eagerbackend.New().(*eagerbackend.Backend)}
	var _ backendsiface.TaskCanceller = backend
	server := machinery.NewServer(&config.Config{TaskCancellation: true}, new(publishRecorder), backend, eagerlock.New())
	require.NoError(t, server.RegisterTask("task", func() error {
		t.Error("The task was run")
		return nil
	}))
	signature := &tasks.Signature{UUID: "id", Name: "task"}
	require.NoError(t, backend.SetStatePending(signature))
	require.NoError(t, server.NewWorker("worker", 1).Process(signature))
	state, err := backend.GetState("id")
	require.NoError(t, err)
	assert.Equal(t, tasks.StateRevoked, state.State)
}

type cancelOnReceived struct{ *eagerbackend.Backend }

func (b *cancelOnReceived) SetStateReceived(signature *tasks.Signature) error {
	if err := b.CancelTask(signature.UUID, time.Hour); err != nil {
		return err
	}
	return b.Backend.SetStateReceived(signature)
}
