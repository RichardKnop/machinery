package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
)

// TestAMQPShortDelays checks that tasks are not lost if their delay is about to end when they
// are sent, for example because saving their state took most of it
func TestAMQPShortDelays(t *testing.T) {
	id := "short_delay_" + uuid.NewString()
	cnf := &config.Config{
		Broker: testenv.RabbitMQ(t), DefaultQueue: id,
		AMQP: &config.AMQPConfig{Exchange: id, ExchangeType: "direct", BindingKey: id},
	}
	broker := amqpbroker.New(cnf)
	broker.SetRegisteredTaskNames([]string{"task"}) // others are not returned as pending

	delays := []time.Duration{500 * time.Microsecond}
	for ms := 1; ms <= 20; ms++ {
		delays = append(delays, time.Duration(ms)*time.Millisecond+500*time.Microsecond)
	}
	for _, delay := range delays {
		eta := time.Now().UTC().Add(delay)
		assert.NoError(t, broker.Publish(context.Background(), &tasks.Signature{Name: "task", ETA: &eta}), "delay %s", delay)
	}

	var pending []*tasks.Signature
	assert.Eventually(t, func() bool {
		var err error
		pending, err = broker.GetPendingTasks(id)
		require.NoError(t, err)
		return len(pending) == len(delays)
	}, 5*time.Second, 100*time.Millisecond)
	assert.Len(t, pending, len(delays), "Tasks were lost")
}
