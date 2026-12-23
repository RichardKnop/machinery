package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	redisbackend "github.com/RichardKnop/machinery/v2/backends/redis"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	redislock "github.com/RichardKnop/machinery/v2/locks/redis"
)

// The broker, backend and lock are usually created with the same addresses
func TestRedisSharedAddressesWithCredentials(t *testing.T) {
	addr := testenv.Redis(t)
	admin := redis.NewClient(&redis.Options{Addr: addr})
	defer admin.Close()
	ctx := context.Background()

	// A user without access to some keys, to be sure that it is used instead of the default one
	const username, password = "machinery_test", "p@ss:word"
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", username, "on", ">"+password, "~auth_*", "+@all").Err())
	defer admin.Do(ctx, "ACL", "DELUSER", username)
	defer admin.Del(ctx, "auth_queue", "auth_task", "auth_lock")

	addrs := []string{username + ":" + password + "@" + addr}
	cnf := &config.Config{DefaultQueue: "auth_queue", Redis: &config.RedisConfig{}}
	broker := redisbroker.NewGR(cnf, addrs, 0)
	backend := redisbackend.NewGR(cnf, addrs, 0)
	lock := redislock.New(cnf, addrs, 0, 1)

	assert.NoError(t, broker.Publish(ctx, &tasks.Signature{UUID: "auth_task", RoutingKey: "auth_queue"}))
	assert.NoError(t, backend.SetStatePending(&tasks.Signature{UUID: "auth_task"}))
	assert.NoError(t, lock.Lock("auth_lock", time.Now().Add(time.Minute).UnixNano()))

	assert.ErrorContains(t, backend.SetStatePending(&tasks.Signature{UUID: "other"}), "NOPERM")
	assert.ErrorContains(t, lock.Lock("other", time.Now().Add(time.Minute).UnixNano()), "NOPERM")
}
