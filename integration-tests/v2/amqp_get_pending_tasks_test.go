package integration_test

import (
	"testing"
	"time"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/backends/result"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	amqpbackend "github.com/RichardKnop/machinery/v2/backends/amqp"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	redislock "github.com/RichardKnop/machinery/v2/locks/redis"
)

func TestAmqpGetPendingTasks(t *testing.T) {
	amqpURL := testenv.RabbitMQ(t)
	redisURL := testenv.Redis(t)

	// AMQP broker, AMQP result backend
	cnf := &config.Config{
		Broker:                  testenv.RabbitMQWithFailover(t),
		MultipleBrokerSeparator: testenv.AMQPURLSeparator,
		DefaultQueue:            "test_queue",
		ResultBackend:           amqpURL,
		AMQP: &config.AMQPConfig{
			Exchange:      "test_exchange",
			ExchangeType:  "direct",
			BindingKey:    "test_task",
			PrefetchCount: 1,
		},
	}

	broker := amqpbroker.New(cnf)
	backend := amqpbackend.New(cnf)
	lock := redislock.New(cnf, []string{redisURL}, 0, 3)
	server := testSetup(cnf, broker, backend, lock)
	declareAMQPQueue(server, t)

	var results []*result.AsyncResult
	signatures := []*tasks.Signature{newAddTask(1, 2), newAddTask(3, 5), newAddTask(6, 7)}
	for _, s := range signatures {
		ar, err := server.SendTask(s)
		if err != nil {
			t.Fatal(err)
		}
		results = append(results, ar)
	}
	pendingMessages, err := server.GetBroker().GetPendingTasks(server.GetConfig().DefaultQueue)
	if err != nil {
		t.Fatal(err)
	}

	if len(pendingMessages) != len(signatures) {
		t.Fatalf(
			"%d pending messages, should be %d",
			len(pendingMessages),
			len(signatures),
		)
	}
	for i := 0; i < len(signatures); i++ {
		compareSigs(t, signatures[i], pendingMessages[i])
	}

	worker := server.NewWorker("test_worker", 0)
	go worker.Launch()
	defer worker.Quit()
	for _, r := range results {
		r.Get(time.Duration(time.Millisecond * 5))
	}

	pendingMessages, err = server.GetBroker().GetPendingTasks(server.GetConfig().DefaultQueue)
	if err != nil {
		t.Fatal(err)
	}

	if len(pendingMessages) != 0 {
		t.Fatalf(
			"%d pending messages, should be 0",
			len(pendingMessages),
		)
	}
}

func compareSigs(t *testing.T, a *tasks.Signature, b *tasks.Signature) {
	if a.UUID != b.UUID {
		t.Errorf("UUID mismatch, %v != %v", a.UUID, b.UUID)
	}
	if a.Name != b.Name {
		t.Errorf("UUID mismatch, %v != %v", a.Name, b.Name)
	}
	if len(a.Args) != len(b.Args) {
		t.Errorf("Arg length mismatch, %v != %v", len(a.Args), len(b.Args))
	}
}
