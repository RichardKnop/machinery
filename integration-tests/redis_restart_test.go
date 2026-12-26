package integration_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	nullbackend "github.com/RichardKnop/machinery/v2/backends/null"
	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// Unreadable messages make the broker return an error, and the worker start it again
func TestRedisWorkerRestart(t *testing.T) {
	addr := testenv.Redis(t)
	brokers := map[string]func(cnf *config.Config) brokersiface.Broker{
		"redigo":   func(cnf *config.Config) brokersiface.Broker { return redisbroker.New(cnf, addr, "", "", "", 0) },
		"go-redis": func(cnf *config.Config) brokersiface.Broker { return redisbroker.NewGR(cnf, []string{addr}, 0) },
		"redigo, lease": func(cnf *config.Config) brokersiface.Broker {
			cnf.Redis.WorkerLease = 1
			return redisbroker.New(cnf, addr, "", "", "", 0)
		},
		"go-redis, lease": func(cnf *config.Config) brokersiface.Broker {
			cnf.Redis.WorkerLease = 1
			return redisbroker.NewGR(cnf, []string{addr}, 0)
		},
	}
	for name, newBroker := range brokers {
		for _, tc := range []struct{ workers, concurrency int }{{1, 1}, {1, 4}, {2, 1}} {
			t.Run(fmt.Sprintf("%s, %d workers, concurrency %d", name, tc.workers, tc.concurrency), func(t *testing.T) {
				t.Parallel()
				testRedisWorkerRestart(t, newBroker, tc.workers, tc.concurrency)
			})
		}
	}
}

func testRedisWorkerRestart(t *testing.T, newBroker func(cnf *config.Config) brokersiface.Broker, workers, concurrency int) {
	const taskCount = 60

	ctx := context.Background()
	client := redis.NewClient(&redis.Options{Addr: testenv.Redis(t)})
	defer client.Close()

	id := "restart_" + uuid.NewString()
	cnf := &config.Config{
		DefaultQueue:  id,
		NoUnixSignals: true,
		Redis: &config.RedisConfig{
			DelayedTasksKey:        id + "_delayed",
			NormalTasksPollPeriod:  100,
			DelayedTasksPollPeriod: 50,
		},
	}
	defer client.Del(ctx, cnf.DefaultQueue, cnf.Redis.DelayedTasksKey)

	server := machinery.NewServer(cnf, newBroker(cnf), nullbackend.New(), eagerlock.New())
	var mutex sync.Mutex
	runs := make(map[int64]int)
	require.NoError(t, server.RegisterTask("task", func(i int64) error {
		mutex.Lock()
		defer mutex.Unlock()
		runs[i]++
		return nil
	}))
	processed := func() int {
		mutex.Lock()
		defer mutex.Unlock()
		return len(runs)
	}

	// Several unreadable messages at once, and some more between tasks
	for i := 0; i < 10; i++ {
		require.NoError(t, client.RPush(ctx, cnf.DefaultQueue, "not JSON").Err())
	}
	require.NoError(t, client.ZAdd(ctx, cnf.Redis.DelayedTasksKey, redis.Z{Score: 1, Member: "not JSON"}).Err())
	for i := 0; i < taskCount; i++ {
		signature := &tasks.Signature{Name: "task", Args: []tasks.Arg{{Type: "int64", Value: int64(i)}}}
		if i%10 == 0 {
			eta := time.Now().UTC().Add(time.Second)
			signature.ETA = &eta
			require.NoError(t, client.RPush(ctx, cnf.DefaultQueue, "not JSON").Err())
		}
		_, err := server.SendTask(signature)
		require.NoError(t, err)
	}

	restarts := make(chan error, 1000)
	stopped := make(chan error, workers)
	var worker *machinery.Worker
	for i := 0; i < workers; i++ {
		worker = server.NewWorker(fmt.Sprintf("worker%d", i), concurrency)
		worker.SetErrorHandler(func(err error) { restarts <- err })
		worker.LaunchAsync(stopped)
	}

	assert.Eventually(t, func() bool { return processed() == taskCount }, 15*time.Second, 20*time.Millisecond,
		"all tasks have to be processed")
	assert.Eventually(t, func() bool {
		return client.LLen(ctx, cnf.DefaultQueue).Val() == 0 && client.ZCard(ctx, cnf.Redis.DelayedTasksKey).Val() == 0
	}, 5*time.Second, 20*time.Millisecond, "no messages should be left")

	go worker.Quit() // stops the broker, and all workers using it
	for i := 0; i < workers; i++ {
		select {
		case err := <-stopped:
			assert.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("worker did not stop")
		}
	}

	assert.NotEmpty(t, restarts)
	mutex.Lock()
	defer mutex.Unlock()
	assert.Len(t, runs, taskCount)
	for i, count := range runs {
		assert.Equal(t, 1, count, "runs of task %d", i)
	}
}
