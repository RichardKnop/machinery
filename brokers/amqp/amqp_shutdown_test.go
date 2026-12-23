package amqp

import (
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"
)

// simultaneousProcessor fails all tasks at the same time, once the expected number is running
type simultaneousProcessor struct {
	doNothingProcessor
	running sync.WaitGroup
}

func (p *simultaneousProcessor) Process(*tasks.Signature) error {
	p.running.Done()
	p.running.Wait()
	return errors.New("failed")
}

func requireReturns(t *testing.T, what string, f func()) {
	t.Helper()

	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return in time", what)
	}
}

func TestStopConsumingAfterSimultaneousErrors(t *testing.T) {
	const count = 10

	for _, concurrency := range []int{0, count} {
		broker := New(&config.Config{}).(*Broker)
		broker.SetRegisteredTaskNames([]string{"task"})
		processor := new(simultaneousProcessor)
		processor.running.Add(count)

		deliveries := make(chan amqp.Delivery, count)
		for i := 0; i < count; i++ {
			deliveries <- amqp.Delivery{Body: []byte(`{"Name": "task"}`)}
		}

		requireReturns(t, "consume", func() {
			assert.EqualError(t, broker.consume(deliveries, concurrency, processor, nil), "failed")
		})
		requireReturns(t, "StopConsuming", broker.StopConsuming)
	}
}

func TestConsumeConnectionLost(t *testing.T) {
	broker := New(&config.Config{}).(*Broker)
	deliveries := make(chan amqp.Delivery)
	close(deliveries)

	// The channel can be closed without the connection being closed
	requireReturns(t, "consume", func() {
		assert.ErrorIs(t, broker.consume(deliveries, 0, doNothingProcessor{}, nil), errDeliveriesClosed)
	})

	closed := make(chan *amqp.Error, 1)
	closed <- amqp.ErrClosed
	requireReturns(t, "consume", func() {
		err := broker.consume(deliveries, 0, doNothingProcessor{}, closed)
		require.Error(t, err)
		assert.Equal(t, amqp.ErrClosed, err, "the reason has to be returned if it is known")
	})

	requireReturns(t, "StopConsuming", broker.StopConsuming)
}
