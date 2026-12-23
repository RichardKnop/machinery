package integration_test

import (
	"context"
	"io"
	"net"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
)

// countingProxy returns the URL of a proxy for RabbitMQ, which counts connections
func countingProxy(t *testing.T) (proxyURL string, opened, open *atomic.Int32) {
	t.Helper()

	target, err := url.Parse(testenv.RabbitMQ(t))
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })

	addr := target.Host
	opened, open = new(atomic.Int32), new(atomic.Int32)
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			opened.Add(1)
			open.Add(1)
			go func() {
				defer open.Add(-1)
				defer client.Close()
				server, err := net.Dial("tcp", addr)
				if err != nil {
					return
				}
				defer server.Close()
				go func() {
					io.Copy(client, server)
					client.Close()
				}()
				io.Copy(server, client)
			}()
		}
	}()
	target.Host = listener.Addr().String()
	return target.String(), opened, open
}

func TestAmqpCloseConnections(t *testing.T) {
	brokerURL, opened, open := countingProxy(t)
	broker := amqpbroker.New(&config.Config{
		Broker:       brokerURL,
		DefaultQueue: "close_queue",
		AMQP:         &config.AMQPConfig{Exchange: "close_exchange", ExchangeType: "direct", BindingKey: "close_queue"},
	}).(*amqpbroker.Broker)

	const rounds = 5
	queues := []string{"close_queue", "close_queue2"}
	for range rounds {
		// Publishing opens a connection for each queue, also after closing them
		for _, queue := range queues {
			require.NoError(t, broker.Publish(context.Background(), &tasks.Signature{UUID: "task", RoutingKey: queue}))
		}
		require.EqualValues(t, len(queues), open.Load())

		require.NoError(t, broker.CloseConnections())
		assert.Eventually(t, func() bool { return open.Load() == 0 }, 5*time.Second, 5*time.Millisecond, "Connections are still open")
		time.Sleep(100 * time.Millisecond) // for connections opened again
		require.Zero(t, open.Load(), "Connections were opened again")
	}
	assert.EqualValues(t, rounds*len(queues), opened.Load())
	assert.NoError(t, broker.CloseConnections(), "There are no connections")
}
