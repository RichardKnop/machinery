package eager_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	eagerbroker "github.com/RichardKnop/machinery/v2/brokers/eager"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func TestLaunchWaitsForQuit(t *testing.T) {
	t.Parallel()

	broker := eagerbroker.New()
	server := machinery.NewServer(&config.Config{NoUnixSignals: true}, broker, eagerbackend.New(), eagerlock.New())
	worker := server.NewWorker("worker", 1)
	broker.(eagerbroker.Mode).AssignWorker(worker)
	// Called each time consuming stops and is started again
	restarts := make(chan error, 1)
	worker.SetErrorHandler(func(err error) {
		select {
		case restarts <- err:
		default:
		}
	})
	runs := 0
	require.NoError(t, server.RegisterTask("task", func() error {
		runs++
		return nil
	}))

	stopped := make(chan error, 1)
	worker.LaunchAsync(stopped)
	_, err := server.SendTask(&tasks.Signature{Name: "task"})
	require.NoError(t, err)
	assert.Equal(t, 1, runs)

	select {
	case <-restarts:
		t.Error("consuming was restarted")
	case <-stopped:
		t.Error("worker stopped on its own")
	case <-time.After(100 * time.Millisecond):
	}

	worker.Quit()
	select {
	case err := <-stopped:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
	}
}
