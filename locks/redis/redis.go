package redis

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/internal/utils"
)

var (
	ErrRedisLockFailed = errors.New("redis lock: failed to acquire lock")
)

// retryInterval is the pause between the attempts of LockWithRetries
const retryInterval = 500 * time.Millisecond

type Lock struct {
	rclient  redis.UniversalClient
	retries  int
	interval time.Duration
}

func New(cnf *config.Config, addrs []string, db, retries int) Lock {
	lock := Lock{retries: max(retries, 0), interval: retryInterval}

	hosts, username, password := utils.SplitRedisAddrs(addrs)
	ropt := &redis.UniversalOptions{
		Addrs:    hosts,
		DB:       db,
		Username: username,
		Password: password,
	}
	if cnf.TLSConfig != nil {
		ropt.TLSConfig = cnf.TLSConfig
	}
	if cnf.Redis != nil {
		ropt.MasterName = cnf.Redis.MasterName
	}

	if cnf.Redis != nil && cnf.Redis.SentinelPassword != "" {
		ropt.SentinelPassword = cnf.Redis.SentinelPassword
	}

	if cnf.Redis != nil && cnf.Redis.ClusterEnabled {
		lock.rclient = redis.NewClusterClient(ropt.Cluster())
	} else {
		lock.rclient = redis.NewUniversalClient(ropt)
	}

	return lock
}

func (r Lock) LockWithRetries(key string, unixTsToExpireNs int64) error {
	for i := 0; i <= r.retries; i++ {
		if i > 0 {
			time.Sleep(r.interval)
			// The lock would have expired already. Its holder is done, so do not take it again.
			if time.Now().UnixNano() > unixTsToExpireNs {
				break
			}
		}

		err := r.Lock(key, unixTsToExpireNs)
		if err == nil {
			// 成功拿到锁，返回
			return nil
		}
	}
	return ErrRedisLockFailed
}

func (r Lock) Lock(key string, unixTsToExpireNs int64) error {
	now := time.Now().UnixNano()
	expiration := time.Duration(unixTsToExpireNs + 1 - now)
	ctx := context.Background()

	success, err := r.rclient.SetNX(ctx, key, unixTsToExpireNs, expiration).Result()
	if err != nil {
		return err
	}

	if success {
		return nil
	}

	// The previous lock can expire at any point here, so a missing value means that it is not held
	timeout, err := parseTimeout(r.rclient.Get(ctx, key))
	if err != nil {
		return err
	}
	if now <= timeout {
		return ErrRedisLockFailed
	}

	// Only the first one replacing the previous lock gets it
	timeout, err = parseTimeout(r.rclient.GetSet(ctx, key, unixTsToExpireNs))
	if err != nil {
		return err
	}
	// Needed even without getting the lock, as GETSET removes the expiration set by its holder
	r.rclient.PExpire(ctx, key, expiration)
	if now <= timeout {
		return ErrRedisLockFailed
	}
	return nil
}

// parseTimeout returns when a lock expires, or 0 if there is none
func parseTimeout(cmd *redis.StringCmd) (int64, error) {
	timeout, err := cmd.Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	return timeout, err
}
