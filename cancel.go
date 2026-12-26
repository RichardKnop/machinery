package machinery

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	backendsiface "github.com/RichardKnop/machinery/v2/backends/iface"
)

var (
	// ErrCancellationDisabled is returned when cancelling a task without setting TaskCancellation
	ErrCancellationDisabled = errors.New("Cancelling tasks needs TaskCancellation in the config")
	// ErrCancellationNotSupported is returned if the result backend does not support cancelling tasks
	ErrCancellationNotSupported = errors.New("Cancelling tasks is not supported by the result backend")
)

// CancelTask makes workers not run a task, if they have not started it yet. This includes delayed
// tasks and retries. The state of the task changes to REVOKED, and none of its callbacks are sent.
//
// It has no effect on tasks which have finished. There is no error if a task is running, has finished
// or does not exist, as this is not always known.
func (server *Server) CancelTask(taskUUID string) error {
	return server.cancelTasks(taskUUID)
}

// CancelGroup cancels all tasks of a group, see CancelTask
func (server *Server) CancelGroup(group *tasks.Group) error {
	return server.cancelTasks(group.GetUUIDs()...)
}

// CancelChain cancels all tasks of a chain, see CancelTask
func (server *Server) CancelChain(chain *tasks.Chain) error {
	uuids := make([]string, len(chain.Tasks))
	for i, signature := range chain.Tasks {
		uuids[i] = signature.UUID
	}
	// The last one first, so that no task is sent in the meantime which is not cancelled yet
	slices.Reverse(uuids)
	return server.cancelTasks(uuids...)
}

// CancelChord cancels the callback and all tasks of a chord, see CancelTask
func (server *Server) CancelChord(chord *tasks.Chord) error {
	return server.cancelTasks(append([]string{chord.Callback.UUID}, chord.Group.GetUUIDs()...)...)
}

func (server *Server) cancelTasks(uuids ...string) error {
	if !server.config.TaskCancellation {
		return ErrCancellationDisabled
	}
	canceller, ok := server.backend.(backendsiface.TaskCanceller)
	if !ok {
		return ErrCancellationNotSupported
	}

	expiresIn := server.config.CancellationsExpireIn
	if expiresIn <= 0 {
		expiresIn = config.DefaultCancellationsExpireIn
	}

	// Cancel as many as possible
	var cancelErrs []error
	for _, uuid := range uuids {
		if uuid == "" {
			cancelErrs = append(cancelErrs, errors.New("Cancel task error: the task has no UUID"))
			continue
		}
		if err := canceller.CancelTask(uuid, time.Duration(expiresIn)*time.Second); err != nil {
			cancelErrs = append(cancelErrs, fmt.Errorf("Cancel task %s error: %w", uuid, err))
		}
	}
	return errors.Join(cancelErrs...)
}

// canceller returns the backend if cancelling tasks is enabled and supported, or nil
func (server *Server) canceller() backendsiface.TaskCanceller {
	if !server.config.TaskCancellation {
		return nil
	}
	canceller, _ := server.backend.(backendsiface.TaskCanceller)
	return canceller
}
