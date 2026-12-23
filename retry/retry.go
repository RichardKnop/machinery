package retry

import (
	"fmt"
	"sync"
	"time"

	"github.com/RichardKnop/machinery/v2/log"
)

// Closure - a useful closure we can use when there is a problem
// connecting to the broker. It uses Fibonacci sequence to space out retry attempts.
// The returned function can be called concurrently
var Closure = func() func(chan int) {
	var mutex sync.Mutex
	next := 0
	fibonacci := Fibonacci()
	return func(stopChan chan int) {
		mutex.Lock()
		retryIn := next
		next = fibonacci()
		mutex.Unlock()

		if retryIn > 0 {
			durationString := fmt.Sprintf("%vs", retryIn)
			duration, _ := time.ParseDuration(durationString)

			log.WARNING.Printf("Retrying in %v seconds", retryIn)

			select {
			case <-stopChan:
				break
			case <-time.After(duration):
				break
			}
		}
	}
}
