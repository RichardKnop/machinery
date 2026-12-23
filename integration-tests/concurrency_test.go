package integration_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	nullbackend "github.com/RichardKnop/machinery/v2/backends/null"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// testBrokers has a function creating each broker which can receive messages with the queue
var testBrokers = map[string]func(t *testing.T, cnf *config.Config) brokersiface.Broker{
	"redigo": func(t *testing.T, cnf *config.Config) brokersiface.Broker {
		return redisbroker.New(cnf, testenv.Redis(t), "", "", "", 0)
	},
	"go-redis": func(t *testing.T, cnf *config.Config) brokersiface.Broker {
		return redisbroker.NewGR(cnf, []string{testenv.Redis(t)}, 0)
	},
	"amqp": func(t *testing.T, cnf *config.Config) brokersiface.Broker {
		cnf.Broker = testenv.RabbitMQ(t)
		cnf.AMQP = &config.AMQPConfig{Exchange: "brokers_exchange", ExchangeType: "direct", BindingKey: cnf.DefaultQueue, PrefetchCount: 10}
		return amqpbroker.New(cnf)
	},
}

// A task with invalid arguments makes the broker return an error, and the worker start it again
// while other tasks are running
func TestConcurrencyLimitAfterErrors(t *testing.T) {
	for name, newBroker := range testBrokers {
		for _, concurrency := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s, concurrency %d", name, concurrency), func(t *testing.T) {
				const taskCount = 12

				cnf := &config.Config{
					DefaultQueue:  fmt.Sprintf("concurrency_%d", time.Now().UnixNano()),
					NoUnixSignals: true,
					Redis:         &config.RedisConfig{NormalTasksPollPeriod: 100},
				}
				server := machinery.NewServer(cnf, newBroker(t, cnf), nullbackend.New(), eagerlock.New())
				var mu sync.Mutex
				running, maxRunning := 0, 0
				runs := make(map[int64]int)
				require.NoError(t, server.RegisterTask("task", func(i int64) error {
					mu.Lock()
					runs[i]++
					running++
					maxRunning = max(maxRunning, running)
					mu.Unlock()
					time.Sleep(150 * time.Millisecond)
					mu.Lock()
					running--
					mu.Unlock()
					return nil
				}))
				for i := range taskCount {
					_, err := server.SendTask(&tasks.Signature{Name: "task", Args: []tasks.Arg{{Type: "int64", Value: int64(i)}}})
					require.NoError(t, err)
					if i%2 == 0 {
						_, err = server.SendTask(&tasks.Signature{Name: "task", Args: []tasks.Arg{{Type: "invalid", Value: 1}}})
						require.NoError(t, err)
					}
				}

				worker := server.NewWorker("", concurrency)
				restarts := make(chan error, 1000)
				worker.SetErrorHandler(func(err error) { restarts <- err })
				stopped := make(chan error, 1)
				worker.LaunchAsync(stopped)
				assert.Eventually(t, func() bool {
					mu.Lock()
					defer mu.Unlock()
					return len(runs) == taskCount && running == 0
				}, 15*time.Second, 20*time.Millisecond, "All tasks have to be run")
				time.Sleep(200 * time.Millisecond) // for tasks run again
				worker.Quit()
				assert.NoError(t, <-stopped)

				assert.NotEmpty(t, restarts)
				mu.Lock()
				defer mu.Unlock()
				assert.LessOrEqual(t, maxRunning, concurrency, "Tasks running at the same time")
				for i, count := range runs {
					assert.Equal(t, 1, count, "Runs of task %d", i)
				}
			})
		}
	}
}

// Messages have to stay available to other workers until they can be run
func TestRedisWorkerOnlyTakesTasksItCanRun(t *testing.T) {
	for _, name := range []string{"redigo", "go-redis"} {
		t.Run(name, func(t *testing.T) {
			const taskCount, concurrency = 8, 2

			cnf := &config.Config{
				DefaultQueue:  fmt.Sprintf("prefetch_%d", time.Now().UnixNano()),
				NoUnixSignals: true,
				Redis:         &config.RedisConfig{NormalTasksPollPeriod: 100},
			}
			server := machinery.NewServer(cnf, testBrokers[name](t, cnf), nullbackend.New(), eagerlock.New())
			started, finish := make(chan struct{}, taskCount), make(chan struct{})
			require.NoError(t, server.RegisterTask("task", func() error {
				started <- struct{}{}
				<-finish
				return nil
			}))
			for range taskCount {
				_, err := server.SendTask(&tasks.Signature{Name: "task"})
				require.NoError(t, err)
			}

			worker := server.NewWorker("worker", concurrency)
			stopped := make(chan error, 1)
			worker.LaunchAsync(stopped)
			for range concurrency {
				<-started
			}
			time.Sleep(300 * time.Millisecond) // for messages received too early
			pending, err := server.GetBroker().GetPendingTasks("")
			require.NoError(t, err)
			assert.Len(t, pending, taskCount-concurrency)

			close(finish)
			for range taskCount - concurrency {
				<-started
			}
			worker.Quit()
			assert.NoError(t, <-stopped)
		})
	}
}
