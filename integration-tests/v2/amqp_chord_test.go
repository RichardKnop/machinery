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

	amqpbackend "github.com/RichardKnop/machinery/v2/backends/amqp"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// Tasks of a group often finish at the same time, so several of them try to trigger the chord
func TestAmqpChordsTriggeredOnce(t *testing.T) {
	const (
		chords    = 25
		groupSize = 4
	)

	cnf := &config.Config{
		Broker:          testenv.RabbitMQ(t),
		DefaultQueue:    "chord_tasks",
		ResultBackend:   testenv.RabbitMQ(t),
		ResultsExpireIn: 3600,
		AMQP: &config.AMQPConfig{
			Exchange:      "chord_exchange",
			ExchangeType:  "direct",
			BindingKey:    "chord_task",
			PrefetchCount: 20,
		},
	}
	server := machinery.NewServer(cnf, amqpbroker.New(cnf), amqpbackend.New(cnf), eagerlock.New())

	var mu sync.Mutex
	triggered := make(map[string]int)
	sums := make(map[string]int64)
	require.NoError(t, server.RegisterTasks(map[string]interface{}{
		"one": func() (int64, error) { return 1, nil },
		"callback": func(id string, results ...int64) error {
			mu.Lock()
			defer mu.Unlock()
			triggered[id]++
			for _, result := range results {
				sums[id] += result
			}
			return nil
		},
	}))

	worker := server.NewWorker("chord_worker", 0)
	defer worker.Quit()
	go worker.Launch()

	for i := 0; i < chords; i++ {
		var signatures []*tasks.Signature
		for j := 0; j < groupSize; j++ {
			signatures = append(signatures, &tasks.Signature{Name: "one"})
		}
		group, err := tasks.NewGroup(signatures...)
		require.NoError(t, err)
		chord, err := tasks.NewChord(group, &tasks.Signature{
			Name: "callback",
			Args: []tasks.Arg{{Type: "string", Value: fmt.Sprint(i)}},
		})
		require.NoError(t, err)
		_, err = server.SendChord(chord, 0)
		require.NoError(t, err)
	}

	assert.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(triggered) == chords
	}, 20*time.Second, 50*time.Millisecond, "every chord has to be triggered")
	time.Sleep(500 * time.Millisecond) // for chords triggered more than once

	mu.Lock()
	defer mu.Unlock()
	assert.Len(t, triggered, chords)
	for id, count := range triggered {
		assert.Equal(t, 1, count, "times chord %s was triggered", id)
		assert.EqualValues(t, groupSize, sums[id], "sum of results of chord %s", id)
	}
}
