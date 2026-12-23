package integration_test

import (
	"fmt"
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	memcachebackend "github.com/RichardKnop/machinery/v2/backends/memcache"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	redislock "github.com/RichardKnop/machinery/v2/locks/redis"
)

func TestAmqpMemcache(t *testing.T) {
	amqpURL := testenv.RabbitMQ(t)
	memcacheURL := testenv.Memcached(t)
	redisURL := testenv.Redis(t)

	// AMQP broker, Memcache result backend
	cnf := &config.Config{
		Broker:        amqpURL,
		DefaultQueue:  "test_queue",
		ResultBackend: fmt.Sprintf("memcache://%v", memcacheURL),
		AMQP: &config.AMQPConfig{
			Exchange:      "test_exchange",
			ExchangeType:  "direct",
			BindingKey:    "test_task",
			PrefetchCount: 1,
		},
	}

	broker := amqpbroker.New(cnf)
	backend := memcachebackend.New(cnf, []string{memcacheURL})
	lock := redislock.New(cnf, []string{redisURL}, 0, 3)
	server := testSetup(cnf, broker, backend, lock)
	declareAMQPQueue(server, t)

	worker := server.NewWorker("test_worker", 0)
	defer worker.Quit()
	go worker.Launch()
	testAll(server, t)
}
