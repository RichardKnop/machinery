package integration_test

import (
	"fmt"
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	redisbackend "github.com/RichardKnop/machinery/v2/backends/redis"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	redislock "github.com/RichardKnop/machinery/v2/locks/redis"
)

func TestRedisGetPendingTasks(t *testing.T) {
	redisURL := testenv.Redis(t)

	// Redis broker, Redis result backend
	cnf := &config.Config{
		Broker:        fmt.Sprintf("redis://%v", redisURL),
		DefaultQueue:  "test_queue",
		ResultBackend: fmt.Sprintf("redis://%v", redisURL),
	}

	broker := redisbroker.New(cnf, redisURL, "", "", "", 0)
	backend := redisbackend.New(cnf, redisURL, "", "", "", 0)
	lock := redislock.New(cnf, []string{redisURL}, 0, 3)
	server := testSetup(cnf, broker, backend, lock)
	pendingMessages, err := server.GetBroker().GetPendingTasks(server.GetConfig().DefaultQueue)
	if err != nil {
		t.Fatal(err)
	}
	if len(pendingMessages) != 0 {
		t.Fatalf(
			"%d pending messages, should be %d",
			len(pendingMessages),
			0,
		)
	}
}
