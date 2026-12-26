package integration_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/backendtest"
	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	redisbackend "github.com/RichardKnop/machinery/v2/backends/redis"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func TestCancelTasks(t *testing.T) {
	redisAddr, amqpURL := testenv.Redis(t), testenv.RabbitMQ(t)

	for name, newBroker := range map[string]func(cnf *config.Config) brokersiface.Broker{
		"amqp":     amqpbroker.New,
		"redigo":   func(cnf *config.Config) brokersiface.Broker { return redisbroker.New(cnf, redisAddr, "", "", "", 0) },
		"go-redis": func(cnf *config.Config) brokersiface.Broker { return redisbroker.NewGR(cnf, []string{redisAddr}, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			id := "cancel_" + uuid.NewString()
			cnf := &config.Config{
				Broker:           amqpURL,
				DefaultQueue:     id,
				NoUnixSignals:    true,
				TaskCancellation: true,
				AMQP:             &config.AMQPConfig{Exchange: id, ExchangeType: "direct", BindingKey: id, PrefetchCount: 3},
				Redis:            &config.RedisConfig{DelayedTasksKey: id + "_delayed", NormalTasksPollPeriod: 100, DelayedTasksPollPeriod: 50},
			}
			server := machinery.NewServer(cnf, newBroker(cnf), redisbackend.NewGR(cnf, []string{redisAddr}, 0), eagerlock.New())
			ran := make(chan string, 100)
			require.NoError(t, server.RegisterTasks(map[string]any{
				"task": func(name string) error {
					ran <- name
					return nil
				},
				"fail": func(name string) error {
					ran <- name
					return errors.New("failed")
				},
			}))

			newTask := func(task, name string) *tasks.Signature {
				signature, err := tasks.NewSignature(task, []tasks.Arg{{Type: "string", Value: name}})
				require.NoError(t, err)
				signature.Immutable = true
				return signature
			}
			delay := func(signature *tasks.Signature, by time.Duration) *tasks.Signature {
				eta := time.Now().UTC().Add(by)
				signature.ETA = &eta
				return signature
			}

			delayed := delay(newTask("task", "delayed"), 2*time.Second)
			delayed.OnSuccess = []*tasks.Signature{newTask("task", "success callback")}
			delayed.OnError = []*tasks.Signature{newTask("task", "error callback")}
			delayedResult, err := server.SendTask(delayed)
			require.NoError(t, err)
			require.NoError(t, server.CancelTask(delayed.UUID))
			_, err = delayedResult.GetWithTimeout(time.Second, 10*time.Millisecond)
			assert.ErrorIs(t, err, tasks.ErrCancelled, "The state has to change before the task is received")

			// No worker is running yet, so these are cancelled while they are in the queue
			queued := newTask("task", "queued")
			_, err = server.SendTask(queued)
			require.NoError(t, err)
			require.NoError(t, server.CancelTask(queued.UUID))

			group, err := tasks.NewGroup(newTask("task", "chord 1"), newTask("task", "chord 2"))
			require.NoError(t, err)
			chord, err := tasks.NewChord(group, newTask("task", "chord callback"))
			require.NoError(t, err)
			_, err = server.SendChord(chord, 0)
			require.NoError(t, err)
			require.NoError(t, server.CancelTask(group.Tasks[1].UUID))

			worker := server.NewWorker("", 3)
			worker.SetErrorHandler(func(err error) { t.Errorf("Error handler called: %v", err) })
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

			chain, err := tasks.NewChain(newTask("task", "chain 1"), delay(newTask("task", "chain 2"), 2*time.Second), newTask("task", "chain 3"))
			require.NoError(t, err)
			chainResult, err := server.SendChain(chain)
			require.NoError(t, err)
			retried := newTask("fail", "retried")
			retried.RetryCount = 3
			retried.RetryTimeout = 1
			_, err = server.SendTask(retried)
			require.NoError(t, err)

			var names []string
			receive := func(count int) {
				for range count {
					select {
					case name := <-ran:
						names = append(names, name)
					case <-time.After(20 * time.Second):
						t.Fatalf("Only %v were run", names)
					}
				}
			}
			receive(3)
			assert.ElementsMatch(t, []string{"chord 1", "chain 1", "retried"}, names)
			require.NoError(t, server.CancelChain(chain))
			require.Eventually(t, func() bool {
				state, err := server.GetBackend().GetState(retried.UUID)
				return err == nil && state.State == tasks.StatePending
			}, 5*time.Second, 5*time.Millisecond, "The retry was not sent")
			require.NoError(t, server.CancelTask(retried.UUID))
			_, err = chainResult.GetWithTimeout(10*time.Second, 10*time.Millisecond)
			assert.ErrorIs(t, err, tasks.ErrCancelled)

			// A task which is delayed for longer runs after the others would have
			_, err = server.SendTask(delay(newTask("task", "last"), 4*time.Second))
			require.NoError(t, err)
			names = nil
			receive(1)
			assert.Equal(t, []string{"last"}, names)
			for _, signature := range []*tasks.Signature{delayed, queued, group.Tasks[1], chain.Tasks[1], retried} {
				state, err := server.GetBackend().GetState(signature.UUID)
				require.NoError(t, err)
				assert.True(t, state.IsRevoked(), "%v is %s", signature.Args[0].Value, state.State)
			}
		})
	}
}

func TestCancelEagerBackend(t *testing.T) {
	t.Parallel()

	backendtest.Cancel(t, eagerbackend.New())
}
