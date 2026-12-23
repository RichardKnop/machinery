package integration_test

import (
	"fmt"
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v1/config"
)

func TestRedisGetPendingTasks(t *testing.T) {
	redisURL := testenv.Redis(t)

	// Redis broker, Redis result backend
	server := testSetup(&config.Config{
		Broker:        fmt.Sprintf("redis://%v", redisURL),
		DefaultQueue:  "test_queue",
		ResultBackend: fmt.Sprintf("redis://%v", redisURL),
		Lock:          fmt.Sprintf("redis://%v", redisURL),
	})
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
