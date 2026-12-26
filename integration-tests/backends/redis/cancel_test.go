package redis_test

import (
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/backendtest"
	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/backends/redis"
	"github.com/RichardKnop/machinery/v2/config"
)

func TestCancel(t *testing.T) {
	t.Run("redigo", func(t *testing.T) {
		t.Parallel()
		backendtest.Cancel(t, redis.New(new(config.Config), testenv.Redis(t), "", "", "", 0))
	})
	t.Run("go-redis", func(t *testing.T) {
		t.Parallel()
		backendtest.Cancel(t, redis.NewGR(new(config.Config), []string{testenv.Redis(t)}, 0))
	})
	t.Run("go-redis cluster", func(t *testing.T) {
		t.Parallel()
		cnf := &config.Config{Redis: &config.RedisConfig{ClusterEnabled: true}}
		backendtest.Cancel(t, redis.NewGR(cnf, []string{testenv.RedisCluster(t)}, 0))
	})
}
