package errs

import (
	"errors"
	"fmt"
)

// ErrCouldNotUnmarshalTaskSignature is returned if a message is not a valid task signature
type ErrCouldNotUnmarshalTaskSignature struct {
	msg    []byte
	reason string
}

// Error implements the error interface
func (e ErrCouldNotUnmarshalTaskSignature) Error() string {
	return fmt.Sprintf("Could not unmarshal '%s' into a task signature: %v", e.msg, e.reason)
}

// NewErrCouldNotUnmarshalTaskSignature returns new ErrCouldNotUnmarshalTaskSignature instance
func NewErrCouldNotUnmarshalTaskSignature(msg []byte, err error) ErrCouldNotUnmarshalTaskSignature {
	return ErrCouldNotUnmarshalTaskSignature{msg: msg, reason: err.Error()}
}

// ErrConsumerStopped indicates that the operation is now illegal because of the consumer being stopped.
var ErrConsumerStopped = errors.New("the server has been stopped")

// ErrStopTaskDeletion indicates that the task should not be deleted from source after task failure
var ErrStopTaskDeletion = errors.New("task should not be deleted")

// ErrRequeueTask is returned by a TaskProcessor if a task has to be delivered again. It was either not
// started, or has failed and could not be sent again to retry it, for example because the result
// backend is not available.
type ErrRequeueTask struct {
	err error
}

// Error implements the error interface
func (e ErrRequeueTask) Error() string {
	return e.err.Error()
}

// Unwrap returns the reason
func (e ErrRequeueTask) Unwrap() error {
	return e.err
}

// NewErrRequeueTask returns new ErrRequeueTask instance
func NewErrRequeueTask(err error) ErrRequeueTask {
	return ErrRequeueTask{err: err}
}

// IsRequeueTask returns whether err or an error it wraps is an ErrRequeueTask
func IsRequeueTask(err error) bool {
	var requeueErr ErrRequeueTask
	return errors.As(err, &requeueErr)
}
