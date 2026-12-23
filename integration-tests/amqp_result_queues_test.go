package integration_test

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	amqpbackend "github.com/RichardKnop/machinery/v2/backends/amqp"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// TestAMQPResultQueuesAreDeleted checks that no queues are left after reading results
func TestAMQPResultQueuesAreDeleted(t *testing.T) {
	const timeout, interval = 20 * time.Second, 5 * time.Millisecond

	amqpURL := testenv.RabbitMQ(t)
	id := "result_queues_" + uuid.NewString()
	cnf := &config.Config{
		Broker: amqpURL, ResultBackend: amqpURL, DefaultQueue: id, NoUnixSignals: true,
		AMQP: &config.AMQPConfig{Exchange: id, ExchangeType: "direct", BindingKey: id, PrefetchCount: 3},
	}
	server := machinery.NewServer(cnf, amqpbroker.New(cnf), amqpbackend.New(cnf), eagerlock.New())
	var runs atomic.Int32
	require.NoError(t, server.RegisterTasks(map[string]any{
		"ok":   func(...int64) (int64, error) { return 1, nil },
		"fail": func(...int64) (int64, error) { return 0, errors.New("some error") },
		"fail once": func() (int64, error) {
			if runs.Add(1) == 1 {
				return 0, tasks.NewErrRetryTaskLater("later", 200*time.Millisecond)
			}
			return 1, nil
		},
	}))
	worker := server.NewWorker("worker", 3)
	worker.SetErrorHandler(func(error) {})
	stopped := make(chan error, 1)
	worker.LaunchAsync(stopped)
	defer func() {
		worker.Quit()
		<-stopped
	}()

	conn, err := amqp091.Dial(amqpURL)
	require.NoError(t, err)
	defer conn.Close()
	exists := func(queue string) bool {
		t.Helper()

		channel, err := conn.Channel()
		require.NoError(t, err)
		defer channel.Close()
		_, err = channel.QueueDeclarePassive(queue, true, true, false, false, nil)
		var amqpErr *amqp091.Error
		if errors.As(err, &amqpErr) && amqpErr.Code == amqp091.NotFound {
			return false
		}
		require.NoError(t, err)
		return true
	}

	for name, send := range map[string]func(t *testing.T) []*tasks.Signature{
		"success": func(t *testing.T) []*tasks.Signature {
			signature := &tasks.Signature{Name: "ok"}
			result, err := server.SendTask(signature)
			require.NoError(t, err)
			assert.True(t, exists(signature.UUID), "The queue is needed until the result is read")
			values, err := result.GetWithTimeout(timeout, interval)
			require.NoError(t, err)
			assert.EqualValues(t, 1, values[0].Interface())

			// The result can be read again using the same AsyncResult
			values, err = result.GetWithTimeout(timeout, interval)
			require.NoError(t, err)
			assert.EqualValues(t, 1, values[0].Interface())
			return []*tasks.Signature{signature}
		},
		"failure": func(t *testing.T) []*tasks.Signature {
			signature := &tasks.Signature{Name: "fail"}
			result, err := server.SendTask(signature)
			require.NoError(t, err)
			_, err = result.GetWithTimeout(timeout, interval)
			require.EqualError(t, err, "some error")
			return []*tasks.Signature{signature}
		},
		"retry": func(t *testing.T) []*tasks.Signature {
			signature := &tasks.Signature{Name: "fail once"}
			result, err := server.SendTask(signature)
			require.NoError(t, err)
			_, err = result.GetWithTimeout(timeout, interval)
			require.NoError(t, err)
			return []*tasks.Signature{signature}
		},
		"chain": func(t *testing.T) []*tasks.Signature {
			chain, err := tasks.NewChain(&tasks.Signature{Name: "ok"}, &tasks.Signature{Name: "ok"})
			require.NoError(t, err)
			result, err := server.SendChain(chain)
			require.NoError(t, err)
			_, err = result.GetWithTimeout(timeout, interval)
			require.NoError(t, err)
			return chain.Tasks
		},
		"failed chain": func(t *testing.T) []*tasks.Signature {
			chain, err := tasks.NewChain(&tasks.Signature{Name: "ok"}, &tasks.Signature{Name: "fail"})
			require.NoError(t, err)
			result, err := server.SendChain(chain)
			require.NoError(t, err)
			_, err = result.GetWithTimeout(timeout, interval)
			require.EqualError(t, err, "some error")
			return chain.Tasks
		},
		"chord": func(t *testing.T) []*tasks.Signature {
			group, err := tasks.NewGroup(&tasks.Signature{Name: "ok"}, &tasks.Signature{Name: "ok"})
			require.NoError(t, err)
			chord, err := tasks.NewChord(group, &tasks.Signature{Name: "ok"})
			require.NoError(t, err)
			result, err := server.SendChord(chord, 0)
			require.NoError(t, err)
			_, err = result.GetWithTimeout(timeout, interval)
			require.NoError(t, err)
			return append(group.Tasks, chord.Callback)
		},
	} {
		t.Run(name, func(t *testing.T) {
			for _, signature := range send(t) {
				assert.False(t, exists(signature.UUID), "The queue of a result was not deleted")
			}
		})
	}
}
