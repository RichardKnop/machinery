package integration_test

import (
	"context"
	"fmt"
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
	defer client.Del(context.Background(), "lock_once", "lock_wait", "lock_zero", "lock_expiry")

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

	t.Run("does not retry after the expiry", func(t *testing.T) {
		lock := redislock.New(&config.Config{}, []string{addr}, 0, 3)
		expiry := in(300 * time.Millisecond)
		assert.NoError(t, lock.LockWithRetries("lock_expiry", expiry))
		assert.Equal(t, redislock.ErrRedisLockFailed, lock.LockWithRetries("lock_expiry", expiry))
	})

	t.Run("one gets the lock while the previous one expires", func(t *testing.T) {
		const servers = 5
		locks := make([]redislock.Lock, servers)
		for i := range locks {
			locks[i] = redislock.New(&config.Config{}, []string{addr}, 0, 0)
		}
		for round := range 500 {
			key := fmt.Sprintf("lock_race_%d", round)
			// The previous lock is not valid any more, and Redis is about to delete it
			previous := time.Now().UnixNano() - 1
			ttl := time.Duration(1+round%3) * time.Millisecond
			assert.NoError(t, client.Set(context.Background(), key, previous, ttl).Err())

			var acquired atomic.Int32
			var wg sync.WaitGroup
			expiry := in(5 * time.Second)
			for _, lock := range locks {
				wg.Go(func() {
					if lock.Lock(key, expiry) == nil {
						acquired.Add(1)
					}
				})
			}
			wg.Wait()
			assert.EqualValues(t, 1, acquired.Load(), "round %d", round)
			left := client.PTTL(context.Background(), key).Val()
			assert.True(t, left > 0 && left <= 5*time.Second, "round %d expires in %s", round, left)
		}
	})

	t.Run("without retries", func(t *testing.T) {
		lock := redislock.New(&config.Config{}, []string{addr}, 0, 0)
		assert.NoError(t, lock.LockWithRetries("lock_zero", in(time.Minute)))
		assert.Equal(t, redislock.ErrRedisLockFailed, lock.LockWithRetries("lock_zero", in(time.Minute)))
	})
}
