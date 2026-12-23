package retry

import (
	"fmt"
	"sync"
	"time"

	"github.com/RichardKnop/machinery/v2/log"
)

// maxWait is the longest time in seconds to wait between attempts
const maxWait = 60

// Closure - a useful closure we can use when there is a problem
// connecting to the broker. It uses Fibonacci sequence to space out retry attempts,
// up to a minute.
// The returned function can be called concurrently
var Closure = func() func(chan int) {
	var mutex sync.Mutex
	next := 0
	fibonacci := Fibonacci()
	return func(stopChan chan int) {
		mutex.Lock()
		retryIn := next
		if next < maxWait {
			next = min(fibonacci(), maxWait)
		}
		mutex.Unlock()

		if retryIn > 0 {
			durationString := fmt.Sprintf("%vs", retryIn)
			duration, _ := time.ParseDuration(durationString)

			log.Warn("Retrying", "retry_in", duration)

			select {
			case <-stopChan:
				break
			case <-time.After(duration):
				break
			}
		}
	}
}
