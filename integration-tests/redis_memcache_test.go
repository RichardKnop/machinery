package integration_test

import (
	"fmt"
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	memcachebackend "github.com/RichardKnop/machinery/v2/backends/memcache"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	redislock "github.com/RichardKnop/machinery/v2/locks/redis"
)

func TestRedisMemcache(t *testing.T) {
	redisURL := testenv.Redis(t)
	memcacheURL := testenv.Memcached(t)

	// Redis broker, Redis result backend
	cnf := &config.Config{
		Broker:        fmt.Sprintf("redis://%v", redisURL),
		DefaultQueue:  "test_queue",
		ResultBackend: fmt.Sprintf("memcache://%v", memcacheURL),
	}

	broker := redisbroker.New(cnf, redisURL, "", "", "", 0)
	backend := memcachebackend.New(cnf, []string{memcacheURL})
	lock := redislock.New(cnf, []string{redisURL}, 0, 3)
	server := testSetup(cnf, broker, backend, lock)

	worker := server.NewWorker("test_worker", 0)
	defer worker.Quit()
	go worker.Launch()
	testAll(server, t)
}
