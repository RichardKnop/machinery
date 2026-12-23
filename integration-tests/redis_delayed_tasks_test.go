package integration_test

import (
	"context"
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

// TestRedisDelayedTasks checks that delayed tasks are moved to their queue once, even if that fails at first
func TestRedisDelayedTasks(t *testing.T) {
	for brokerName, newBroker := range map[string]func(cnf *config.Config, addr string) brokersiface.Broker{
		"redigo": func(cnf *config.Config, addr string) brokersiface.Broker {
			return redisbroker.New(cnf, addr, "", "", "", 0)
		},
		"go-redis": func(cnf *config.Config, addr string) brokersiface.Broker {
			return redisbroker.NewGR(cnf, []string{addr}, 0)
		},
	} {
		type setup struct {
			client     redis.UniversalClient // not using the proxy
			cnf        *config.Config
			send       func(delay time.Duration)
			ran        chan struct{}
			expectOnce func()
		}
		// start starts several workers connected to workerAddr
		start := func(t *testing.T, addr, workerAddr string, cluster bool) setup {
			id := "delayed_" + uuid.NewString() // tests running in parallel must not share it
			cnf := &config.Config{
				DefaultQueue:  id,
				NoUnixSignals: true,
				Redis:         &config.RedisConfig{DelayedTasksKey: id + "_delayed", DelayedTasksPollPeriod: 20, ClusterEnabled: cluster},
			}
			client := redis.NewClient(&redis.Options{Addr: addr})
			s := setup{client: client, cnf: cnf, ran: make(chan struct{}, 100)}
			t.Cleanup(func() {
				client.Del(context.Background(), id)
				client.Del(context.Background(), id+"_delayed")
				client.Close()
			})
			for range 3 {
				server := machinery.NewServer(cnf, newBroker(cnf, workerAddr), nullbackend.New(), eagerlock.New())
				require.NoError(t, server.RegisterTask("task", func() error {
					s.ran <- struct{}{}
					return nil
				}))
				worker := server.NewWorker("worker", 1)
				if workerAddr != addr {
					// Only move tasks. One received during an outage is lost, as Redis has removed it.
					worker = server.NewCustomQueueWorker("worker", 1, id+"_other")
				}
				worker.SetErrorHandler(func(error) {})
				stopped := make(chan error, 1)
				worker.LaunchAsync(stopped)
				t.Cleanup(func() {
					go worker.Quit()
					select {
					case <-stopped:
					case <-time.After(20 * time.Second):
						t.Error("The worker did not stop")
					}
				})
			}
			sender := machinery.NewServer(cnf, newBroker(cnf, addr), nullbackend.New(), eagerlock.New())
			s.send = func(delay time.Duration) {
				t.Helper()
				eta := time.Now().UTC().Add(delay)
				_, err := sender.SendTask(&tasks.Signature{Name: "task", ETA: &eta})
				require.NoError(t, err)
			}
			s.expectOnce = func() {
				t.Helper()
				select {
				case <-s.ran:
				case <-time.After(20 * time.Second):
					t.Fatal("The task was lost")
				}
				time.Sleep(500 * time.Millisecond) // for tasks run again
				assert.Empty(t, s.ran, "The task was run again")
				left, err := client.ZCard(context.Background(), cnf.Redis.DelayedTasksKey).Result()
				assert.NoError(t, err)
				assert.Zero(t, left, "The task is still delayed")
			}
			return s
		}

		for name, forward := range map[string]bool{"command lost": false, "reply lost": true} {
			t.Run(brokerName+", "+name, func(t *testing.T) {
				t.Parallel()

				addr := testenv.Redis(t)
				proxy := newUnreliableProxy(t, addr)
				s := start(t, addr, proxy.addr, false)
				fault := &proxyFault{commands: []string{"rpush", "evalsha"}, forward: forward, started: make(chan struct{})}
				proxy.mu.Lock()
				proxy.fault = fault
				proxy.mu.Unlock()

				s.send(500 * time.Millisecond)
				select {
				case <-fault.started:
				case <-time.After(10 * time.Second):
					t.Fatal("The task was not moved")
				}
				time.Sleep(2 * time.Second) // longer than the retries of go-redis
				proxy.setDown(false)

				queued := func() int64 {
					n, err := s.client.LLen(context.Background(), s.cnf.DefaultQueue).Result()
					assert.NoError(t, err)
					return n
				}
				assert.Eventually(t, func() bool { return queued() > 0 }, 20*time.Second, 10*time.Millisecond, "The task was lost")
				time.Sleep(500 * time.Millisecond) // for tasks moved again
				assert.EqualValues(t, 1, queued())
				left, err := s.client.ZCard(context.Background(), s.cnf.Redis.DelayedTasksKey).Result()
				assert.NoError(t, err)
				assert.Zero(t, left, "The task is still delayed")
			})
		}

		for name, cluster := range map[string]bool{"queue fails": false, "queue of a cluster fails": true} {
			t.Run(brokerName+", "+name, func(t *testing.T) {
				t.Parallel()

				addr := testenv.Redis(t)
				if cluster {
					addr = testenv.RedisCluster(t)
				}
				s := start(t, addr, addr, cluster)
				ctx := context.Background()

				// Adding a task to the queue fails, as it is not a list
				require.NoError(t, s.client.Set(ctx, s.cnf.DefaultQueue, "", 0).Err())
				s.send(300 * time.Millisecond)
				time.Sleep(1500 * time.Millisecond)
				left, err := s.client.ZCard(ctx, s.cnf.Redis.DelayedTasksKey).Result()
				require.NoError(t, err)
				assert.EqualValues(t, 1, left, "The task was lost")
				require.NoError(t, s.client.Del(ctx, s.cnf.DefaultQueue).Err())

				if cluster {
					// It is moved after a minute, so do not wait for it
					require.NoError(t, s.client.ZRemRangeByRank(ctx, s.cnf.Redis.DelayedTasksKey, 0, -1).Err())
					s.send(300 * time.Millisecond)
				}
				s.expectOnce()
			})
		}
	}
}
