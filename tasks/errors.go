package tasks

import (
	"fmt"
	"time"
)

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
