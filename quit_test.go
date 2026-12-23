package machinery_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/brokers/iface"
	"github.com/RichardKnop/machinery/v2/config"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// When a process receives a signal, all of its workers quit
func TestSeveralWorkersQuit(t *testing.T) {
	t.Parallel()

	const unreachable = "127.0.0.1:1"
	for name, newBroker := range map[string]func(cnf *config.Config) iface.Broker{
		"amqp":     func(cnf *config.Config) iface.Broker { return amqpbroker.New(cnf) },
		"redigo":   func(cnf *config.Config) iface.Broker { return redisbroker.New(cnf, unreachable, "", "", "", 0) },
		"go-redis": func(cnf *config.Config) iface.Broker { return redisbroker.NewGR(cnf, []string{unreachable}, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cnf := &config.Config{
				Broker:        "amqp://" + unreachable,
				DefaultQueue:  "queue",
				NoUnixSignals: true,
				AMQP:          &config.AMQPConfig{},
				Redis:         &config.RedisConfig{},
			}
			server := machinery.NewServer(cnf, newBroker(cnf), eagerbackend.New(), eagerlock.New())

			stopped := make(chan error, 2)
			workers := []*machinery.Worker{server.NewWorker("worker1", 1), server.NewWorker("worker2", 1)}
			for _, worker := range workers {
				worker.LaunchAsync(stopped)
			}
			for _, worker := range workers {
				go assert.NotPanics(t, worker.Quit)
			}
			for range workers {
				select {
				case <-stopped:
				case <-time.After(10 * time.Second):
					t.Fatal("worker did not stop")
				}
			}
			assert.NotPanics(t, workers[0].Quit)
		})
	}
}
