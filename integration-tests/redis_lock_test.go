package integration_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	redislock "github.com/RichardKnop/machinery/v2/locks/redis"
)

func TestRedisLock(t *testing.T) {
	addr := testenv.Redis(t)
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	defer client.Del(context.Background(), "lock_once", "lock_wait", "lock_zero")

	in := func(d time.Duration) int64 { return time.Now().Add(d).UnixNano() }

	t.Run("only one gets the lock", func(t *testing.T) {
		var acquired atomic.Int32
		var wg sync.WaitGroup
		for range 10 {
			lock := redislock.New(&config.Config{}, []string{addr}, 0, 1)
			wg.Go(func() {
				if err := lock.Lock("lock_once", in(time.Minute)); err == nil {
					acquired.Add(1)
				} else {
					assert.Equal(t, redislock.ErrRedisLockFailed, err)
				}
			})
		}
		wg.Wait()
		assert.EqualValues(t, 1, acquired.Load())
	})

	t.Run("retries until the lock expires", func(t *testing.T) {
		lock := redislock.New(&config.Config{}, []string{addr}, 0, 3)
		assert.NoError(t, lock.Lock("lock_wait", in(700*time.Millisecond)))
		assert.NoError(t, lock.LockWithRetries("lock_wait", in(time.Minute)))
		assert.Equal(t, redislock.ErrRedisLockFailed, lock.LockWithRetries("lock_wait", in(time.Minute)))
	})

	t.Run("without retries", func(t *testing.T) {
		lock := redislock.New(&config.Config{}, []string{addr}, 0, 0)
		assert.NoError(t, lock.LockWithRetries("lock_zero", in(time.Minute)))
		assert.Equal(t, redislock.ErrRedisLockFailed, lock.LockWithRetries("lock_zero", in(time.Minute)))
	})
}
