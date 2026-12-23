package integration_test

import (
	"fmt"
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v1"
	"github.com/RichardKnop/machinery/v1/config"
)

func TestAmqpRedis(t *testing.T) {
	amqpURL := testenv.LegacyRabbitMQ(t)
	redisURL := testenv.Redis(t)

	// AMQP broker, Redis result backend
	server := testSetup(&config.Config{
		Broker:        amqpURL,
		DefaultQueue:  "test_queue",
		ResultBackend: fmt.Sprintf("redis://%v", redisURL),
		Lock:          "eager",
		AMQP: &config.AMQPConfig{
			Exchange:      "test_exchange",
			ExchangeType:  "direct",
			BindingKey:    "test_task",
			PrefetchCount: 1,
		},
	})
	declareAMQPQueue(server, t)

	worker := server.(*machinery.Server).NewWorker("test_worker", 0)
	defer worker.Quit()
	go worker.Launch()
	testAll(server, t)
}
