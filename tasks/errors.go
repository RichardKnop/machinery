package tasks

import (
	"errors"
	"fmt"
	"time"
)

// ErrTooManyRecoveries is the error of a task which is not run again, as its workers have crashed or lost
// their connection too often while running it. See MaxRecoveries of config.RedisConfig.
var ErrTooManyRecoveries = errors.New("Workers running the task crashed or lost their connection too often")

// ErrCancelled is returned when getting the result of a task which was cancelled
var ErrCancelled = errors.New("Task was cancelled")

// ErrRetryTaskLater makes a worker retry the task returning it. Other errors can implement Retriable.
type ErrRetryTaskLater struct {
	msg     string
	retryIn time.Duration
}

// RetryIn returns time.Duration from now when task should be retried
func (e ErrRetryTaskLater) RetryIn() time.Duration {
	return e.retryIn
}

// Error implements the error interface
func (e ErrRetryTaskLater) Error() string {
	return fmt.Sprintf("Task error: %s Will retry in: %s", e.msg, e.retryIn)
}

// NewErrRetryTaskLater returns new ErrRetryTaskLater instance
func NewErrRetryTaskLater(msg string, retryIn time.Duration) ErrRetryTaskLater {
	return ErrRetryTaskLater{msg: msg, retryIn: retryIn}
}

// Retriable can be implemented by errors. A task returning such an error, which can be wrapped, is
// retried after the duration returned by RetryIn.
type Retriable interface {
	RetryIn() time.Duration
}
