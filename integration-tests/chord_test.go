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
	dynamodbbackend "github.com/RichardKnop/machinery/v2/backends/dynamodb"
	backendsiface "github.com/RichardKnop/machinery/v2/backends/iface"
	memcachebackend "github.com/RichardKnop/machinery/v2/backends/memcache"
	mongobackend "github.com/RichardKnop/machinery/v2/backends/mongo"
	redisbackend "github.com/RichardKnop/machinery/v2/backends/redis"
	amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// allBackends has a function creating each result backend which stores results
var allBackends = map[string]func(t *testing.T, cnf *config.Config) (backendsiface.Backend, error){
	"amqp": func(t *testing.T, cnf *config.Config) (backendsiface.Backend, error) {
		cnf.ResultBackend = testenv.RabbitMQ(t)
		return amqpbackend.New(cnf), nil
	},
	"dynamodb": func(t *testing.T, cnf *config.Config) (backendsiface.Backend, error) {
		cnf.DynamoDB = setupDynamoDB(t)
		return dynamodbbackend.New(cnf)
	},
	"memcache": func(t *testing.T, cnf *config.Config) (backendsiface.Backend, error) {
		return memcachebackend.New(cnf, []string{testenv.Memcached(t)}), nil
	},
	"mongodb": func(t *testing.T, cnf *config.Config) (backendsiface.Backend, error) {
		cnf.ResultBackend = testenv.MongoDB(t)
		return mongobackend.New(cnf)
	},
	"redis (redigo)": func(t *testing.T, cnf *config.Config) (backendsiface.Backend, error) {
		return redisbackend.New(cnf, testenv.Redis(t), "", "", "", 0), nil
	},
	"redis (go-redis)": func(t *testing.T, cnf *config.Config) (backendsiface.Backend, error) {
		return redisbackend.NewGR(cnf, []string{testenv.Redis(t)}, 0), nil
	},
}

// Tasks of a group often finish at the same time, so several of them try to trigger the chord
func TestChordsTriggeredOnce(t *testing.T) {
	for name, newBackend := range allBackends {
		t.Run(name, func(t *testing.T) {
			testChordsTriggeredOnce(t, newBackend)
		})
	}
}

func testChordsTriggeredOnce(t *testing.T, newBackend func(*testing.T, *config.Config) (backendsiface.Backend, error)) {
	const (
		chords    = 25
		groupSize = 4
	)

	cnf := &config.Config{
		Broker:          testenv.RabbitMQ(t),
		DefaultQueue:    "chord_tasks",
		ResultsExpireIn: 3600,
		AMQP: &config.AMQPConfig{
			Exchange:      "chord_exchange",
			ExchangeType:  "direct",
			BindingKey:    "chord_task",
			PrefetchCount: 20,
		},
	}
	backend, err := newBackend(t, cnf)
	require.NoError(t, err)
	server := machinery.NewServer(cnf, amqpbroker.New(cnf), backend, eagerlock.New())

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
