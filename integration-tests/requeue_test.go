package integration_test

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	backendsiface "github.com/RichardKnop/machinery/v2/backends/iface"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// outageBackend fails to save that a task was received while it is down
type outageBackend struct {
	backendsiface.Backend
	down     atomic.Bool
	attempts atomic.Int32
}

func (b *outageBackend) SetStateReceived(signature *tasks.Signature) error {
	if b.down.Load() {
		b.attempts.Add(1)
		return errors.New("backend is down")
	}
	return b.Backend.SetStateReceived(signature)
}

func TestTasksAreKeptDuringBackendOutages(t *testing.T) {
	const taskCount = 20

	redisAddr, amqpURL := testenv.Redis(t), testenv.RabbitMQ(t)

	for name, newBroker := range map[string]func(cnf *config.Config) brokersiface.Broker{
		"amqp":     amqpbroker.New,
		"redigo":   func(cnf *config.Config) brokersiface.Broker { return redisbroker.New(cnf, redisAddr, "", "", "", 0) },
		"go-redis": func(cnf *config.Config) brokersiface.Broker { return redisbroker.NewGR(cnf, []string{redisAddr}, 0) },
		"redigo, lease": func(cnf *config.Config) brokersiface.Broker {
			cnf.Redis.WorkerLease = 1
			return redisbroker.New(cnf, redisAddr, "", "", "", 0)
		},
		"go-redis, lease": func(cnf *config.Config) brokersiface.Broker {
			cnf.Redis.WorkerLease = 1
			return redisbroker.NewGR(cnf, []string{redisAddr}, 0)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			id := "requeue_" + uuid.NewString()
			cnf := &config.Config{
				Broker:        amqpURL,
				DefaultQueue:  id,
				NoUnixSignals: true,
				AMQP:          &config.AMQPConfig{Exchange: id, ExchangeType: "direct", BindingKey: id, PrefetchCount: 3},
				Redis:         &config.RedisConfig{DelayedTasksKey: id + "_delayed", NormalTasksPollPeriod: 100},
			}
			backend := &outageBackend{Backend: eagerbackend.New()}
			backend.down.Store(true)
			server := machinery.NewServer(cnf, newBroker(cnf), backend, eagerlock.New())
			ran := make(chan int64, 10*taskCount)
			require.NoError(t, server.RegisterTask("task", func(i int64) error {
				ran <- i
				return nil
			}))

			worker := server.NewWorker("", 3)
			worker.SetErrorHandler(func(error) {})
			stopped := make(chan error, 1)
			worker.LaunchAsync(stopped)
			t.Cleanup(func() {
				go worker.Quit()
				select {
				case <-stopped:
				case <-time.After(20 * time.Second):
					t.Error("The worker did not stop")
				}
			})

			for i := range taskCount {
				_, err := server.SendTask(&tasks.Signature{Name: "task", Args: []tasks.Arg{{Type: "int64", Value: i}}})
				require.NoError(t, err)
			}
			require.Eventually(t, func() bool { return backend.attempts.Load() > 5 }, 20*time.Second, 10*time.Millisecond)
			assert.Less(t, backend.attempts.Load(), int32(50), "Tasks are received again without waiting")
			backend.down.Store(false)

			runs := make(map[int64]int)
			timeout := time.After(30 * time.Second)
			for len(runs) < taskCount {
				select {
				case i := <-ran:
					runs[i]++
				case <-timeout:
					t.Fatalf("Only %d of %d tasks were run", len(runs), taskCount)
				}
			}
			for i, count := range runs {
				assert.Equal(t, 1, count, "Task %d", i)
			}
		})
	}
}
