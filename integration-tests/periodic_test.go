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

	nullbackend "github.com/RichardKnop/machinery/v2/backends/null"
	eagerbroker "github.com/RichardKnop/machinery/v2/brokers/eager"
	redislock "github.com/RichardKnop/machinery/v2/locks/redis"
)

// TestPeriodicTaskSentOnce checks that only one of several servers sends a task each second
func TestPeriodicTaskSentOnce(t *testing.T) {
	t.Parallel()

	addr := testenv.Redis(t)
	name := fmt.Sprintf("periodic_%d", time.Now().UnixNano())
	var mu sync.Mutex
	runs := make(map[int64]int) // by second

	for range 5 {
		broker := eagerbroker.New()
		cnf := &config.Config{}
		server := machinery.NewServer(cnf, broker, nullbackend.New(), redislock.New(cnf, []string{addr}, 0, 3))
		broker.(eagerbroker.Mode).AssignWorker(server.NewWorker("worker", 1))
		require.NoError(t, server.RegisterTask("task", func() error {
			mu.Lock()
			defer mu.Unlock()
			runs[time.Now().Unix()]++
			return nil
		}))
		require.NoError(t, server.RegisterPeriodicTask("* * * * * *", name, &tasks.Signature{Name: "task"}))
	}

	time.Sleep(8 * time.Second)
	mu.Lock()
	defer mu.Unlock()
	assert.GreaterOrEqual(t, len(runs), 7, "Seconds without a run")
	for second, count := range runs {
		assert.Equal(t, 1, count, "second %d", second)
	}
}
