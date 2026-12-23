package memcache_test

import (
	"testing"
	"time"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v1/backends/memcache"
	"github.com/RichardKnop/machinery/v1/config"
	"github.com/RichardKnop/machinery/v1/tasks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGroupCompleted(t *testing.T) {
	memcacheURL := testenv.Memcached(t)

	groupUUID := "testGroupUUID"
	task1 := &tasks.Signature{
		UUID:      "testTaskUUID1",
		GroupUUID: groupUUID,
	}
	task2 := &tasks.Signature{
		UUID:      "testTaskUUID2",
		GroupUUID: groupUUID,
	}

	backend := memcache.New(new(config.Config), []string{memcacheURL})

	// Cleanup before the test
	backend.PurgeState(task1.UUID)
	backend.PurgeState(task2.UUID)
	backend.PurgeGroupMeta(groupUUID)

	groupCompleted, err := backend.GroupCompleted(groupUUID, 2)
	if assert.Error(t, err) {
		assert.False(t, groupCompleted)
		assert.Equal(t, "memcache: cache miss", err.Error())
	}

	require.NoError(t, backend.InitGroup(groupUUID, []string{task1.UUID, task2.UUID}))

	groupCompleted, err = backend.GroupCompleted(groupUUID, 2)
	if assert.Error(t, err) {
		assert.False(t, groupCompleted)
		assert.Equal(t, "memcache: cache miss", err.Error())
	}

	require.NoError(t, backend.SetStatePending(task1))
	require.NoError(t, backend.SetStateStarted(task2))
	groupCompleted, err = backend.GroupCompleted(groupUUID, 2)
	if assert.NoError(t, err) {
		assert.False(t, groupCompleted)
	}

	taskResults := []*tasks.TaskResult{new(tasks.TaskResult)}
	require.NoError(t, backend.SetStateStarted(task1))
	require.NoError(t, backend.SetStateSuccess(task2, taskResults))
	groupCompleted, err = backend.GroupCompleted(groupUUID, 2)
	if assert.NoError(t, err) {
		assert.False(t, groupCompleted)
	}

	require.NoError(t, backend.SetStateFailure(task1, "Some error"))
	groupCompleted, err = backend.GroupCompleted(groupUUID, 2)
	if assert.NoError(t, err) {
		assert.True(t, groupCompleted)
	}
}

func TestGetState(t *testing.T) {
	memcacheURL := testenv.Memcached(t)

	signature := &tasks.Signature{
		UUID:      "testTaskUUID",
		GroupUUID: "testGroupUUID",
	}

	backend := memcache.New(new(config.Config), []string{memcacheURL})

	go func() {
		assert.NoError(t, backend.SetStatePending(signature))
		time.Sleep(2 * time.Millisecond)
		assert.NoError(t, backend.SetStateReceived(signature))
		time.Sleep(2 * time.Millisecond)
		assert.NoError(t, backend.SetStateStarted(signature))
		time.Sleep(2 * time.Millisecond)
		taskResults := []*tasks.TaskResult{
			{
				Type:  "float64",
				Value: 2,
			},
		}
		assert.NoError(t, backend.SetStateSuccess(signature, taskResults))
	}()

	var (
		taskState *tasks.TaskState
		err       error
	)
	deadline := time.Now().Add(10 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Fatalf("task did not complete in time, last state: %+v, last error: %v", taskState, err)
		}

		taskState, err = backend.GetState(signature.UUID)
		if taskState == nil {
			require.EqualError(t, err, "memcache: cache miss")
			continue
		}

		assert.NoError(t, err)
		if taskState.IsCompleted() {
			break
		}
	}
}

func TestPurgeState(t *testing.T) {
	memcacheURL := testenv.Memcached(t)

	signature := &tasks.Signature{
		UUID:      "testTaskUUID",
		GroupUUID: "testGroupUUID",
	}

	backend := memcache.New(new(config.Config), []string{memcacheURL})

	require.NoError(t, backend.SetStatePending(signature))
	taskState, err := backend.GetState(signature.UUID)
	assert.NotNil(t, taskState)
	assert.NoError(t, err)

	backend.PurgeState(taskState.TaskUUID)
	taskState, err = backend.GetState(signature.UUID)
	assert.Nil(t, taskState)
	assert.Error(t, err)
}
