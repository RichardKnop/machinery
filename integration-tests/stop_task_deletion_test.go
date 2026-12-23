package integration_test

import (
	"errors"
	"fmt"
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

// StopTaskDeletionOnError is only for SQS, it must not make other brokers return an error
func TestStopTaskDeletionOnError(t *testing.T) {
	for name, newBroker := range map[string]func(cnf *config.Config) brokersiface.Broker{
		"redigo": func(cnf *config.Config) brokersiface.Broker {
			return redisbroker.New(cnf, testenv.Redis(t), "", "", "", 0)
		},
		"go-redis": func(cnf *config.Config) brokersiface.Broker {
			return redisbroker.NewGR(cnf, []string{testenv.Redis(t)}, 0)
		},
		"amqp": func(cnf *config.Config) brokersiface.Broker {
			cnf.Broker = testenv.RabbitMQ(t)
			cnf.AMQP = &config.AMQPConfig{Exchange: "deletion_exchange", ExchangeType: "direct", BindingKey: cnf.DefaultQueue, PrefetchCount: 1}
			return amqpbroker.New(cnf)
		},
	} {
		t.Run(name, func(t *testing.T) {
			cnf := &config.Config{
				DefaultQueue:  fmt.Sprintf("deletion_%d", time.Now().UnixNano()),
				NoUnixSignals: true,
				Redis:         &config.RedisConfig{NormalTasksPollPeriod: 100},
			}
			server := machinery.NewServer(cnf, newBroker(cnf), nullbackend.New(), eagerlock.New())
			finished := make(chan struct{})
			require.NoError(t, server.RegisterTasks(map[string]interface{}{
				"fail":   func() error { return errors.New("failed") },
				"finish": func() error { close(finished); return nil },
			}))
			for _, task := range []string{"fail", "finish"} {
				_, err := server.SendTask(&tasks.Signature{Name: task, StopTaskDeletionOnError: true})
				require.NoError(t, err)
			}

			worker := server.NewWorker("worker", 1)
			errs := make(chan error, 100)
			worker.SetErrorHandler(func(err error) { errs <- err })
			stopped := make(chan error, 1)
			worker.LaunchAsync(stopped)
			select {
			case <-finished:
			case <-time.After(10 * time.Second):
				t.Fatal("The tasks were not run")
			}
			worker.Quit()
			assert.NoError(t, <-stopped)

			close(errs)
			var messages []string
			for err := range errs {
				messages = append(messages, err.Error())
			}
			assert.Equal(t, []string{"failed"}, messages)
		})
	}
}
