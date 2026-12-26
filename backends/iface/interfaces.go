package iface

import (
	"time"

	"github.com/RichardKnop/machinery/v2/tasks"
)

// Backend - a common interface for all result backends
type Backend interface {
	// Group related functions
	InitGroup(groupUUID string, taskUUIDs []string) error
	GroupCompleted(groupUUID string, groupTaskCount int) (bool, error)
	GroupTaskStates(groupUUID string, groupTaskCount int) ([]*tasks.TaskState, error)
	TriggerChord(groupUUID string) (bool, error)

	// Setting / getting task state
	SetStatePending(signature *tasks.Signature) error
	SetStateReceived(signature *tasks.Signature) error
	SetStateStarted(signature *tasks.Signature) error
	SetStateRetry(signature *tasks.Signature) error
	SetStateSuccess(signature *tasks.Signature, results []*tasks.TaskResult) error
	SetStateFailure(signature *tasks.Signature, err string) error
	GetState(taskUUID string) (*tasks.TaskState, error)

	// Purging stored stored tasks states and group meta data
	IsAMQP() bool
	PurgeState(taskUUID string) error
	PurgeGroupMeta(groupUUID string) error
}

// TaskCanceller is implemented by backends which support cancelling tasks. Use a type assertion to
// get it from a Backend.
type TaskCanceller interface {
	// CancelTask saves that a task is cancelled, and keeps this for the given time. It is separate
	// from the state, which workers change without reading it. The state is only changed to REVOKED if
	// it is still PENDING or RETRY, in one step. The task does not have to exist.
	CancelTask(taskUUID string, expiresIn time.Duration) error
	// CancelledTasks returns those of the given tasks which are cancelled
	CancelledTasks(taskUUIDs ...string) ([]string, error)
	// SetStateRevoked is called by a worker instead of running a cancelled task
	SetStateRevoked(signature *tasks.Signature) error
}
