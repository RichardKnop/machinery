package redis

import (
	"time"

	"github.com/RichardKnop/machinery/v2/log"
)

// requeueTask returns a task to its queue after an error. It was removed from Redis when it was
// received, so this is tried again until it works, or until stopping. The result backend often uses
// the same Redis, which is not available in this case.
//
// It waits afterwards, so that the task is not received again straight away by the same slot.
func requeueTask(push func() error, message []byte, stopChan <-chan int, pause time.Duration) {
	// wait returns false after stopping
	wait := func() bool {
		select {
		case <-stopChan:
			return false
		case <-time.After(pause):
			return true
		}
	}

	for running := true; ; {
		err := push()
		if err == nil {
			break
		}
		if !running {
			log.Error("Failed to requeue a message, it is lost", "message", string(message), "error", err)
			return
		}
		log.Warn("Failed to requeue a message, trying again", "error", err)
		running = wait() // there is one more attempt after stopping
	}
	wait()
}
