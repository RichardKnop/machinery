package result_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2/backends/eager"
	"github.com/RichardKnop/machinery/v2/backends/iface"
	"github.com/RichardKnop/machinery/v2/backends/result"
	"github.com/RichardKnop/machinery/v2/tasks"
)

func TestGetResultOfCancelledTask(t *testing.T) {
	t.Parallel()

	backend := eager.New()
	first, last := &tasks.Signature{UUID: "first"}, &tasks.Signature{UUID: "last"}
	require.NoError(t, backend.(iface.TaskCanceller).SetStateRevoked(first))
	require.NoError(t, backend.SetStatePending(last))

	for name, results := range map[string]getter{
		"task":  result.NewAsyncResult(first, backend),
		"chain": result.NewChainAsyncResult([]*tasks.Signature{first, last}, backend),
		"chord": result.NewChordAsyncResult([]*tasks.Signature{first}, last, backend),
	} {
		_, err := results.Get(sleep)
		assert.ErrorIs(t, err, tasks.ErrCancelled, name)
		_, err = results.GetWithTimeout(timeout, sleep)
		assert.ErrorIs(t, err, tasks.ErrCancelled, name)
	}
}
