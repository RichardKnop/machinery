package mongo_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2/backends/mongo"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"
)

func TestInvalidURL(t *testing.T) {
	t.Parallel()

	backend, err := mongo.New(&config.Config{ResultBackend: "mongodb://localhost:invalid"})
	require.NoError(t, err)

	// It connects when it is first used, which has to keep failing without panicking
	for i := 0; i < 2; i++ {
		assert.Error(t, backend.InitGroup("group", []string{"task"}))
		assert.Error(t, backend.SetStatePending(&tasks.Signature{UUID: "task"}))
		_, err = backend.GetState("task")
		assert.Error(t, err)
	}
}
