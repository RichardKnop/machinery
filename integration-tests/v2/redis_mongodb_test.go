package integration_test

import (
	"fmt"
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	mongobackend "github.com/RichardKnop/machinery/v2/backends/mongo"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	redislock "github.com/RichardKnop/machinery/v2/locks/redis"
)

func TestRedisMongodb(t *testing.T) {
	redisURL := testenv.Redis(t)
	mongodbURL := testenv.MongoDB(t)

	// Redis broker, MongoDB result backend
	cnf := &config.Config{
		Broker:          fmt.Sprintf("redis://%v", redisURL),
		DefaultQueue:    "test_queue",
		ResultsExpireIn: 30,
		ResultBackend:   mongodbURL,
	}

	broker := redisbroker.New(cnf, redisURL, "", "", "", 0)
	backend, err := mongobackend.New(cnf)
	if err != nil {
		t.Fatal(err)
	}
	lock := redislock.New(cnf, []string{redisURL}, 0, 3)
	server := testSetup(cnf, broker, backend, lock)

	worker := server.NewWorker("test_worker", 0)
	defer worker.Quit()
	go worker.Launch()
	testAll(server, t)
}
