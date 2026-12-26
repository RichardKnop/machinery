package integration_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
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

// These are set for the process started by TestRedisWorkerCrash
const (
	crashDriverEnv = "MACHINERY_TEST_CRASH_DRIVER"
	crashAddrEnv   = "MACHINERY_TEST_CRASH_ADDR"
	crashQueueEnv  = "MACHINERY_TEST_CRASH_QUEUE"
)

const leaseCluster = "go-redis cluster"

var leaseDrivers = []string{"redigo", "go-redis", leaseCluster}

func leaseServer(driver, addr, queue string) *machinery.Server {
	cnf := &config.Config{
		DefaultQueue:  queue,
		NoUnixSignals: true,
		Redis: &config.RedisConfig{
			DelayedTasksKey: queue + "_delayed",
			WorkerLease:     1,
			ClusterEnabled:  driver == leaseCluster,
		},
	}
	var broker brokersiface.Broker
	if driver == "redigo" {
		broker = redisbroker.New(cnf, addr, "", "", "", 0)
	} else {
		broker = redisbroker.NewGR(cnf, []string{addr}, 0)
	}
	return machinery.NewServer(cnf, broker, nullbackend.New(), eagerlock.New())
}

func leaseAddr(t *testing.T, driver string) string {
	t.Helper()

	if driver == leaseCluster {
		return testenv.RedisCluster(t)
	}
	return testenv.Redis(t)
}

// leaseRuns records tasks which were run
type leaseRuns struct {
	mu  sync.Mutex
	ids []int64
}

func (r *leaseRuns) add(id int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ids = append(r.ids, id)
}

func (r *leaseRuns) get() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64{}, r.ids...)
}

// launchLeaseWorker returns a function which stops the worker
func launchLeaseWorker(t *testing.T, server *machinery.Server, concurrency int) func() {
	t.Helper()

	worker := server.NewWorker("", concurrency)
	stopped := make(chan error, 1)
	worker.LaunchAsync(stopped)
	var once sync.Once
	stop := func() {
		once.Do(func() {
			go worker.Quit()
			select {
			case <-stopped:
			case <-time.After(20 * time.Second):
				t.Error("The worker did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func sendLeaseTasks(t *testing.T, server *machinery.Server, count int) {
	t.Helper()

	for i := range count {
		_, err := server.SendTask(&tasks.Signature{Name: "task", Args: []tasks.Arg{{Type: "int64", Value: i}}})
		require.NoError(t, err)
	}
}

// TestRedisWorkerCrashProcess is not a test, but the worker which TestRedisWorkerCrash kills
func TestRedisWorkerCrashProcess(t *testing.T) {
	driver := os.Getenv(crashDriverEnv)
	if driver == "" {
		t.Skip("Only used by TestRedisWorkerCrash")
	}

	server := leaseServer(driver, os.Getenv(crashAddrEnv), os.Getenv(crashQueueEnv))
	require.NoError(t, server.RegisterTask("task", func(int64) error { select {} }))
	require.NoError(t, server.NewWorker("", 3).Launch())
}

func TestRedisWorkerCrash(t *testing.T) {
	const taskCount = 5

	for _, driver := range leaseDrivers {
		t.Run(driver, func(t *testing.T) {
			t.Parallel()

			addr := leaseAddr(t, driver)
			queue := "crash_" + uuid.NewString()
			client := redis.NewClient(&redis.Options{Addr: addr})
			t.Cleanup(func() { client.Close() })
			queued := func() int64 { return client.LLen(context.Background(), queue).Val() }

			server := leaseServer(driver, addr, queue)
			var runs leaseRuns
			require.NoError(t, server.RegisterTask("task", func(i int64) error {
				runs.add(i)
				return nil
			}))
			sendLeaseTasks(t, server, taskCount)

			crashing := exec.Command(os.Args[0], "-test.run=^TestRedisWorkerCrashProcess$")
			crashing.Env = append(os.Environ(), crashDriverEnv+"="+driver, crashAddrEnv+"="+addr, crashQueueEnv+"="+queue)
			require.NoError(t, crashing.Start())
			t.Cleanup(func() { _ = crashing.Process.Kill() })
			require.Eventually(t, func() bool { return queued() == taskCount-3 }, 20*time.Second, 10*time.Millisecond)

			require.NoError(t, crashing.Process.Kill())
			_ = crashing.Wait()
			assert.EqualValues(t, taskCount-3, queued(), "The tasks were not running")

			// All tasks are kept in their order, those which were running are first. The new worker
			// is only started once they are back, so another one has to recover them.
			recovering := leaseServer(driver, addr, queue)
			recoveringWorker := recovering.NewWorker("", 1)
			recoveringWorker.SetPreConsumeHandler(func(*machinery.Worker) bool {
				time.Sleep(10 * time.Millisecond)
				return false
			})
			stopped := make(chan error, 1)
			recoveringWorker.LaunchAsync(stopped)
			assert.Eventually(t, func() bool { return queued() == taskCount }, 10*time.Second, 10*time.Millisecond, "Tasks are lost")
			recoveringWorker.Quit()
			<-stopped

			launchLeaseWorker(t, server, 1)
			require.Eventually(t, func() bool { return len(runs.get()) >= taskCount }, 10*time.Second, 10*time.Millisecond)
			ids := runs.get()
			slices.Sort(ids[:3]) // they were running at the same time
			assert.Equal(t, []int64{0, 1, 2, 3, 4}, ids)
		})
	}
}

// Tasks can take longer than the lease, and must not run on other workers in the meantime
func TestRedisLeaseIsRenewed(t *testing.T) {
	for _, driver := range leaseDrivers {
		t.Run(driver, func(t *testing.T) {
			t.Parallel()

			addr := leaseAddr(t, driver)
			queue := "renew_" + uuid.NewString()
			var runs leaseRuns
			var stops []func()
			for range 2 {
				server := leaseServer(driver, addr, queue)
				require.NoError(t, server.RegisterTask("task", func(i int64) error {
					runs.add(i)
					time.Sleep(4 * time.Second)
					return nil
				}))
				stops = append(stops, launchLeaseWorker(t, server, 2))
			}
			sendLeaseTasks(t, leaseServer(driver, addr, queue), 3)
			require.Eventually(t, func() bool { return len(runs.get()) == 3 }, 10*time.Second, 10*time.Millisecond)
			for _, stop := range stops {
				stop() // waits for the tasks
			}
			assert.ElementsMatch(t, []int64{0, 1, 2}, runs.get())

			client := redis.NewClient(&redis.Options{Addr: addr})
			defer client.Close()
			keys, err := client.Keys(context.Background(), fmt.Sprintf("*%s*", queue)).Result()
			require.NoError(t, err)
			for _, key := range keys {
				assert.NotContains(t, key, "processing", "Finished tasks are left")
				assert.NotEqual(t, queue, key, "Tasks were requeued")
			}
		})
	}
}

// Redis moves a task to the worker, but the connection is lost before it gets the reply
func TestRedisLeaseReplyLost(t *testing.T) {
	addr := testenv.Redis(t)

	for _, driver := range []string{"redigo", "go-redis"} {
		t.Run(driver, func(t *testing.T) {
			t.Parallel()

			queue := "reply_" + uuid.NewString()
			sender := leaseServer(driver, addr, queue)
			sendLeaseTasks(t, sender, 1)

			proxy := newUnreliableProxy(t, addr)
			fault := &proxyFault{commands: []string{"blmove"}, forward: true, started: make(chan struct{})}
			proxy.fault = fault
			server := leaseServer(driver, proxy.addr, queue)
			var runs leaseRuns
			require.NoError(t, server.RegisterTask("task", func(i int64) error {
				runs.add(i)
				return nil
			}))
			launchLeaseWorker(t, server, 1)
			select {
			case <-fault.started:
			case <-time.After(10 * time.Second):
				t.Fatal("The task was not received")
			}
			proxy.setDown(false)

			assert.Eventually(t, func() bool { return len(runs.get()) > 0 }, 20*time.Second, 10*time.Millisecond, "The task is lost")
			time.Sleep(2 * time.Second)
			assert.Equal(t, []int64{0}, runs.get())
		})
	}
}
