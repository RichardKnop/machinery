package retry_test

import (
	"bytes"
	"log/slog"
	"regexp"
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

func TestClosureLimitsWait(t *testing.T) {
	restore := slog.Default()
	defer slog.SetDefault(restore)
	var out bytes.Buffer
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))

	retryFunc := retry.Closure()
	stopChan := make(chan int)
	close(stopChan) // do not wait
	for range 14 {
		retryFunc(stopChan)
	}

	var waits []string
	for _, match := range regexp.MustCompile(`retry_in=(\S+)`).FindAllStringSubmatch(out.String(), -1) {
		waits = append(waits, match[1])
	}
	assert.Equal(t, []string{"1s", "1s", "2s", "3s", "5s", "8s", "13s", "21s", "34s", "55s", "1m0s", "1m0s", "1m0s"}, waits)
}
