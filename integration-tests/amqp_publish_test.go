package integration_test

import (
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// setupAMQPPublish returns a server using queues of its own, named after the test.
// No worker has ever been started for them.
func setupAMQPPublish(t *testing.T) (*machinery.Server, *amqp.Channel) {
	t.Helper()

	amqpURL := testenv.RabbitMQ(t)
	cnf := &config.Config{
		Broker:       amqpURL,
		DefaultQueue: t.Name() + "_queue",
		AMQP: &config.AMQPConfig{
			Exchange:      t.Name() + "_exchange",
			ExchangeType:  "direct",
			BindingKey:    t.Name() + "_key",
			PrefetchCount: 1,
		},
	}
	server := testSetup(cnf, amqpbroker.New(cnf), eagerbackend.New(), eagerlock.New())

	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	channel, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}

	return server, channel
}

// waitForMessages waits until a queue holds the expected number of messages
func waitForMessages(t *testing.T, channel *amqp.Channel, queue string, expected int) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for {
		state, err := channel.QueueDeclarePassive(queue, true, false, false, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		if state.Messages == expected {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue %s has %d messages, expected %d", queue, state.Messages, expected)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func sendTask(t *testing.T, server *machinery.Server, signature *tasks.Signature) {
	t.Helper()

	if _, err := server.SendTask(signature); err != nil {
		t.Fatal(err)
	}
}

func TestAmqpPublishBeforeWorkerStarts(t *testing.T) {
	server, channel := setupAMQPPublish(t)
	cnf := server.GetConfig()

	sendTask(t, server, newAddTask(1, 1))
	waitForMessages(t, channel, cnf.DefaultQueue, 1)

	// Nothing would ever consume a queue named after the binding key
	if _, err := channel.QueueDeclarePassive(cnf.AMQP.BindingKey, true, false, false, false, nil); err == nil {
		t.Errorf("unexpected queue %s", cnf.AMQP.BindingKey)
	}
}

func TestAmqpPublishDelayedBeforeWorkerStarts(t *testing.T) {
	server, channel := setupAMQPPublish(t)

	sendTask(t, server, newDelayTask(time.Now().UTC().Add(100*time.Millisecond)))
	waitForMessages(t, channel, server.GetConfig().DefaultQueue, 1)
}

func TestAmqpPublishWithCustomRoutingKey(t *testing.T) {
	server, channel := setupAMQPPublish(t)
	cnf := server.GetConfig()

	custom := newAddTask(1, 1)
	custom.RoutingKey = t.Name() + "_custom"
	sendTask(t, server, custom)
	waitForMessages(t, channel, custom.RoutingKey, 1)

	// The name of the default queue is a valid routing key too, tasks have to reach the
	// queue using either of the keys
	sendTask(t, server, newAddTask(1, 1))
	byName := newAddTask(1, 1)
	byName.RoutingKey = cnf.DefaultQueue
	sendTask(t, server, byName)
	waitForMessages(t, channel, cnf.DefaultQueue, 2)
}

func TestAmqpDelayedTasksKeepPriority(t *testing.T) {
	for _, delayedQueue := range []string{"", "delayed"} {
		t.Run("delayed queue "+delayedQueue, func(t *testing.T) {
			server, channel := setupAMQPPublish(t)
			cnf := server.GetConfig()
			cnf.AMQP.QueueDeclareArgs = config.QueueDeclareArgs{"x-max-priority": 10}
			if delayedQueue != "" {
				cnf.AMQP.DelayedQueue = t.Name() + "_" + delayedQueue
			}

			for _, priority := range []uint8{1, 9} {
				task := newDelayTask(time.Now().UTC().Add(200 * time.Millisecond))
				task.Priority = priority
				sendTask(t, server, task)
			}
			waitForMessages(t, channel, cnf.DefaultQueue, 2)

			for _, expected := range []uint8{9, 1} {
				message, ok, err := channel.Get(cnf.DefaultQueue, true)
				if err != nil || !ok {
					t.Fatalf("no message received, error: %v", err)
				}
				if message.Priority != expected {
					t.Errorf("priority is %d, expected %d", message.Priority, expected)
				}
			}
		})
	}
}
