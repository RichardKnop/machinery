package redis

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRequeueTask(t *testing.T) {
	t.Parallel()

	const pause = 20 * time.Millisecond

	// push fails the given number of times
	push := func(failures int) (func() error, *int) {
		calls := new(int)
		return func() error {
			*calls++
			if *calls <= failures {
				return errors.New("unavailable")
			}
			return nil
		}, calls
	}

	t.Run("tries until it works", func(t *testing.T) {
		t.Parallel()

		f, calls := push(3)
		start := time.Now()
		requeueTask(f, nil, make(chan int), pause)
		assert.Equal(t, 4, *calls)
		assert.GreaterOrEqual(t, time.Since(start), 4*pause, "It has to wait after requeuing too")
	})

	t.Run("does not wait after stopping", func(t *testing.T) {
		t.Parallel()

		stopped := make(chan int)
		close(stopped)
		for failures, expected := range map[int]int{0: 1, 1: 2, 100: 2} {
			f, calls := push(failures)
			start := time.Now()
			requeueTask(f, nil, stopped, time.Minute)
			assert.Equal(t, expected, *calls)
			assert.Less(t, time.Since(start), 10*time.Second)
		}
	})
}
