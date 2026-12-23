package retry_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/RichardKnop/machinery/v2/retry"
)

func TestClosureConcurrently(t *testing.T) {
	t.Parallel()

	retryFunc := retry.Closure()
	stopChan := make(chan int)
	close(stopChan) // do not wait

	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			retryFunc(stopChan)
		}()
	}
	wg.Wait()
	assert.Less(t, time.Since(start), time.Second)
}
