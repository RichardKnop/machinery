package machinery_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"

	backend "github.com/RichardKnop/machinery/v2/backends/null"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	lock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func TestQuitInErrorHandler(t *testing.T) {
	t.Parallel()

	const addr = "127.0.0.1:1" // nothing listens there

	for name, newBroker := range map[string]func(cnf *config.Config) brokersiface.Broker{
		"amqp":     amqpbroker.New,
		"redigo":   func(cnf *config.Config) brokersiface.Broker { return redisbroker.New(cnf, addr, "", "", "", 0) },
		"go-redis": func(cnf *config.Config) brokersiface.Broker { return redisbroker.NewGR(cnf, []string{addr}, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cnf := &config.Config{
				Broker:        "amqp://" + addr,
				DefaultQueue:  "queue",
				NoUnixSignals: true,
				AMQP:          &config.AMQPConfig{},
			}
			server := machinery.NewServer(cnf, newBroker(cnf), backend.New(), lock.New())
			worker := server.NewWorker("worker", 1)
			failures := 0
			worker.SetErrorHandler(func(err error) {
				assert.Error(t, err)
				failures++
				if failures == 2 {
					worker.Quit()
				}
			})

			stopped := make(chan error, 1)
			worker.LaunchAsync(stopped)
			select {
			case <-stopped:
				assert.Equal(t, 2, failures)
			case <-time.After(20 * time.Second):
				t.Fatal("The worker did not stop")
			}
		})
	}
}
