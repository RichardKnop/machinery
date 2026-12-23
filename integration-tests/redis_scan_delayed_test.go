package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
)

func TestRedisScanDelayedTasks(t *testing.T) {
	const taskCount = 1000 // Redis returns all of them at once if there are only a few

	addr := testenv.Redis(t)
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()

	for name, newBroker := range map[string]func(cnf *config.Config) brokersiface.Broker{
		"redigo":   func(cnf *config.Config) brokersiface.Broker { return redisbroker.New(cnf, addr, "", "", "", 0) },
		"go-redis": func(cnf *config.Config) brokersiface.Broker { return redisbroker.NewGR(cnf, []string{addr}, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			cnf := &config.Config{Redis: &config.RedisConfig{DelayedTasksKey: "scan_" + name}}
			broker := newBroker(cnf)
			scanner := broker.(brokersiface.DelayedTaskScanner)
			defer client.Del(context.Background(), cnf.Redis.DelayedTasksKey)

			found, cursor, err := scanner.ScanDelayedTasks(0, 10)
			require.NoError(t, err)
			assert.Empty(t, found)
			assert.Zero(t, cursor)

			eta := time.Now().UTC().Add(time.Hour)
			for i := 0; i < taskCount; i++ {
				require.NoError(t, broker.Publish(context.Background(), &tasks.Signature{UUID: fmt.Sprintf("task%d", i), ETA: &eta}))
			}

			seen := make(map[string]bool)
			calls := 0
			for {
				found, cursor, err = scanner.ScanDelayedTasks(cursor, 50)
				require.NoError(t, err)
				assert.Less(t, len(found), taskCount/2)
				for _, signature := range found {
					seen[signature.UUID] = true
				}
				calls++
				if cursor == 0 {
					break
				}
				require.Less(t, calls, taskCount)
			}
			assert.Len(t, seen, taskCount)
			assert.Greater(t, calls, 1)

			_, _, err = scanner.ScanDelayedTasks(0, 0)
			assert.Error(t, err)
		})
	}
}
