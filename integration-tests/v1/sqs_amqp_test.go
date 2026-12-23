package integration_test

import (
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v1"
	"github.com/RichardKnop/machinery/v1/config"
)

func TestSQSAmqp(t *testing.T) {
	sqsURL, sqsConfig := setupSQS(t, "test_queue")
	amqpURL := testenv.LegacyRabbitMQ(t)

	// SQS broker, AMQP result backend
	server := testSetup(&config.Config{
		Broker:        sqsURL,
		DefaultQueue:  "test_queue",
		ResultBackend: amqpURL,
		Lock:          "eager",
		SQS:           sqsConfig,
		AMQP: &config.AMQPConfig{
			Exchange:      "test_exchange",
			ExchangeType:  "direct",
			BindingKey:    "test_task",
			PrefetchCount: 1,
		},
	})

	worker := server.(*machinery.Server).NewWorker("test_worker", 10) // the SQS broker does not support unlimited concurrency (0)
	defer worker.Quit()
	go worker.Launch()
	testAllSQS(server, t)
}
