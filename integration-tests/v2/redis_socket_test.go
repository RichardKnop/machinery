package integration_test

import (
	"fmt"
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	redisbackend "github.com/RichardKnop/machinery/v2/backends/redis"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func TestRedisSocket(t *testing.T) {
	redisSocket := testenv.RedisSocket(t)

	// Redis broker, Redis result backend
	cnf := &config.Config{
		Broker:        fmt.Sprintf("redis+socket://%v", redisSocket),
		DefaultQueue:  "test_queue",
		ResultBackend: fmt.Sprintf("redis+socket://%v", redisSocket),
	}

	broker := redisbroker.New(cnf, "", "", "", redisSocket, 0)
	backend := redisbackend.New(cnf, "", "", "", redisSocket, 0)
	lock := eagerlock.New()
	server := testSetup(cnf, broker, backend, lock)

	worker := server.NewWorker("test_worker", 0)
	defer worker.Quit()
	go worker.Launch()
	testAll(server, t)
}
