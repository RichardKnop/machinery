package integration_test

import (
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	amqpbackend "github.com/RichardKnop/machinery/v2/backends/amqp"
	sqsbroker "github.com/RichardKnop/machinery/v2/brokers/sqs"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func TestSQSAmqp(t *testing.T) {
	sqsURL, sqsConfig := setupSQS(t, "test_queue")
	amqpURL := testenv.RabbitMQ(t)

	// SQS broker, AMQP result backend
	cnf := &config.Config{
		Broker:        sqsURL,
		DefaultQueue:  "test_queue",
		ResultBackend: amqpURL,
		SQS:           sqsConfig,
		AMQP: &config.AMQPConfig{
			Exchange:      "test_exchange",
			ExchangeType:  "direct",
			BindingKey:    "test_task",
			PrefetchCount: 1,
		},
	}

	broker, err := sqsbroker.New(cnf)
	if err != nil {
		t.Fatal(err)
	}
	backend := amqpbackend.New(cnf)
	lock := eagerlock.New()
	server := testSetup(cnf, broker, backend, lock)

	worker := server.NewWorker("test_worker", 10) // the SQS broker does not support unlimited concurrency (0)
	defer worker.Quit()
	go worker.Launch()
	testAllSQS(server, t)
}
