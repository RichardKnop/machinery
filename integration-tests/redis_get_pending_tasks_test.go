package integration_test

import (
	"context"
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

func TestRedisGetPendingAndDelayedTasks(t *testing.T) {
	addr := testenv.Redis(t)
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	ctx := context.Background()

	uuids := func(signatures []*tasks.Signature) []string {
		result := []string{}
		for _, signature := range signatures {
			result = append(result, signature.UUID)
		}
		return result
	}

	for name, newBroker := range map[string]func(cnf *config.Config) brokersiface.Broker{
		"redigo":   func(cnf *config.Config) brokersiface.Broker { return redisbroker.New(cnf, addr, "", "", "", 0) },
		"go-redis": func(cnf *config.Config) brokersiface.Broker { return redisbroker.NewGR(cnf, []string{addr}, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			queue, otherQueue, delayedKey := "pending_"+name, "pending_other_"+name, "delayed_"+name
			defer client.Del(ctx, queue, otherQueue, delayedKey)
			broker := newBroker(&config.Config{DefaultQueue: queue, Redis: &config.RedisConfig{DelayedTasksKey: delayedKey}})

			assertTasks := func(pending, other, delayed []string) {
				t.Helper()

				signatures, err := broker.GetPendingTasks("") // the default queue
				require.NoError(t, err)
				assert.Equal(t, pending, uuids(signatures))
				signatures, err = broker.GetPendingTasks(otherQueue)
				require.NoError(t, err)
				assert.Equal(t, other, uuids(signatures))
				signatures, err = broker.GetDelayedTasks()
				require.NoError(t, err)
				assert.Equal(t, delayed, uuids(signatures))
			}
			assertTasks([]string{}, []string{}, []string{})

			soon, later, past := time.Now().UTC().Add(time.Hour), time.Now().UTC().Add(2*time.Hour), time.Now().UTC().Add(-time.Hour)
			for _, signature := range []*tasks.Signature{
				{UUID: "first", RoutingKey: queue},
				{UUID: "past", RoutingKey: queue, ETA: &past},
				{UUID: "other", RoutingKey: otherQueue},
				{UUID: "later", RoutingKey: queue, ETA: &later},
				{UUID: "soon", RoutingKey: queue, ETA: &soon},
			} {
				require.NoError(t, broker.Publish(ctx, signature))
			}
			// Reading them does not remove them
			for range 2 {
				assertTasks([]string{"first", "past"}, []string{"other"}, []string{"soon", "later"})
			}

			require.NoError(t, client.RPush(ctx, queue, "invalid").Err())
			_, err := broker.GetPendingTasks(queue)
			assert.Error(t, err)
			require.NoError(t, client.ZAdd(ctx, delayedKey, redis.Z{Member: "invalid"}).Err())
			_, err = broker.GetDelayedTasks()
			assert.Error(t, err)
		})
	}
}
