package null_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	nullbackend "github.com/RichardKnop/machinery/v2/backends/null"
	eagerbroker "github.com/RichardKnop/machinery/v2/brokers/eager"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func newChord(t *testing.T) *tasks.Chord {
	t.Helper()

	group, err := tasks.NewGroup(&tasks.Signature{Name: "task"}, &tasks.Signature{Name: "task"})
	require.NoError(t, err)
	chord, err := tasks.NewChord(group, &tasks.Signature{Name: "callback"})
	require.NoError(t, err)
	return chord
}

func TestGroupsAndChords(t *testing.T) {
	t.Parallel()

	broker := eagerbroker.New()
	server := machinery.NewServer(&config.Config{}, broker, nullbackend.New(), eagerlock.New())
	worker := server.NewWorker("worker", 1)
	broker.(eagerbroker.Mode).AssignWorker(worker)

	runs, callbacks := 0, 0
	require.NoError(t, server.RegisterTasks(map[string]interface{}{
		"task":     func() error { runs++; return nil },
		"callback": func() error { callbacks++; return nil },
	}))

	_, err := server.SendChord(newChord(t), 1)
	assert.ErrorIs(t, err, machinery.ErrChordsNotSupported)
	assert.Zero(t, runs, "tasks of the chord were sent")

	// Sent by another process, which may use an older version
	for _, signature := range newChord(t).Group.Tasks {
		assert.NoError(t, worker.Process(signature))
	}
	assert.Equal(t, 2, runs)
	assert.Zero(t, callbacks)

	// Groups without a callback work
	group, err := tasks.NewGroup(&tasks.Signature{Name: "task"}, &tasks.Signature{Name: "task"})
	require.NoError(t, err)
	_, err = server.SendGroup(group, 1)
	assert.NoError(t, err)
	assert.Equal(t, 4, runs)
}
