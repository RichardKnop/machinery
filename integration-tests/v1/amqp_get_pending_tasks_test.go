package integration_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v1"
	"github.com/RichardKnop/machinery/v1/backends/result"
	"github.com/RichardKnop/machinery/v1/config"
	"github.com/RichardKnop/machinery/v1/tasks"
)

func TestAmqpGetPendingTasks(t *testing.T) {
	amqpURL := testenv.LegacyRabbitMQ(t)
	redisURL := testenv.Redis(t)

	// AMQP broker, AMQP result backend
	server := testSetup(&config.Config{
		Broker:                  testenv.LegacyRabbitMQWithFailover(t),
		MultipleBrokerSeparator: testenv.AMQPURLSeparator,
		DefaultQueue:            "test_queue",
		ResultBackend:           amqpURL,
		Lock:                    fmt.Sprintf("redis://%v", redisURL),
		AMQP: &config.AMQPConfig{
			Exchange:      "test_exchange",
			ExchangeType:  "direct",
			BindingKey:    "test_task",
			PrefetchCount: 1,
		},
	})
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

	worker := server.(*machinery.Server).NewWorker("test_worker", 0)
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
