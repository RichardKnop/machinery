package integration_test

import (
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v1"
	"github.com/RichardKnop/machinery/v1/config"
)

func TestAmqpAmqp(t *testing.T) {
	amqpURL := testenv.LegacyRabbitMQ(t)

	// AMQP broker, AMQP result backend
	server := testSetup(&config.Config{
		Broker:                  testenv.LegacyRabbitMQWithFailover(t),
		MultipleBrokerSeparator: testenv.AMQPURLSeparator,
		DefaultQueue:            "test_queue",
		ResultBackend:           amqpURL,
		Lock:                    "eager",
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
