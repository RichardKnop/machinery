package eager_test

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/RichardKnop/machinery/v2/backends/eager"
	"github.com/RichardKnop/machinery/v2/tasks"
)

// Finds races when run with the race detector
func TestConcurrentUse(t *testing.T) {
	t.Parallel()

	backend := eager.New()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			group, task := fmt.Sprintf("group%d", i), &tasks.Signature{UUID: fmt.Sprintf("task%d", i)}
			assert.NoError(t, backend.InitGroup(group, []string{task.UUID}))
			assert.NoError(t, backend.SetStatePending(task))
			assert.NoError(t, backend.SetStateSuccess(task, nil))

			completed, err := backend.GroupCompleted(group, 1)
			assert.NoError(t, err)
			assert.True(t, completed)
			states, err := backend.GroupTaskStates(group, 1)
			assert.NoError(t, err)
			assert.Len(t, states, 1)

			assert.NoError(t, backend.PurgeState(task.UUID))
			assert.NoError(t, backend.PurgeGroupMeta(group))
		}()
	}
	wg.Wait()
}
