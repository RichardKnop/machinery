package integration_test

import (
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	mongobackend "github.com/RichardKnop/machinery/v2/backends/mongo"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func TestAmqpMongodb(t *testing.T) {
	amqpURL := testenv.RabbitMQ(t)
	mongodbURL := testenv.MongoDB(t)

	// AMQP broker, MongoDB result backend
	cnf := &config.Config{
		Broker:          amqpURL,
		DefaultQueue:    "test_queue",
		ResultsExpireIn: 30,
		ResultBackend:   mongodbURL,
		AMQP: &config.AMQPConfig{
			Exchange:      "test_exchange",
			ExchangeType:  "direct",
			BindingKey:    "test_task",
			PrefetchCount: 1,
		},
	}

	broker := amqpbroker.New(cnf)
	backend, err := mongobackend.New(cnf)
	if err != nil {
		t.Fatal(err)
	}
	lock := eagerlock.New()
	server := testSetup(cnf, broker, backend, lock)
	declareAMQPQueue(server, t)

	worker := server.NewWorker("test_worker", 0)
	defer worker.Quit()
	go worker.Launch()
	testAll(server, t)
}
