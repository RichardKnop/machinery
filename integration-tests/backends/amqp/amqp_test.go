package amqp_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/backends/amqp"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newConfig(t *testing.T) *config.Config {
	return &config.Config{
		Broker:                  testenv.RabbitMQWithFailover(t),
		MultipleBrokerSeparator: testenv.AMQPURLSeparator,
		DefaultQueue:            "test_queue",
		ResultBackend:           testenv.RabbitMQ(t),
		AMQP: &config.AMQPConfig{
			Exchange:      "test_exchange",
			ExchangeType:  "direct",
			BindingKey:    "test_task",
			PrefetchCount: 1,
		},
	}
}

func TestGroupCompleted(t *testing.T) {
	groupUUID := "testGroupUUID"
	groupTaskCount := 2
	task1 := &tasks.Signature{
		UUID:           "testTaskUUID1",
		GroupUUID:      groupUUID,
		GroupTaskCount: groupTaskCount,
	}
	task2 := &tasks.Signature{
		UUID:           "testTaskUUID2",
		GroupUUID:      groupUUID,
		GroupTaskCount: groupTaskCount,
	}

	backend := amqp.New(newConfig(t))

	// Cleanup before the test
	backend.PurgeState(task1.UUID)
	backend.PurgeState(task2.UUID)
	backend.PurgeGroupMeta(groupUUID)

	groupCompleted, err := backend.GroupCompleted(groupUUID, groupTaskCount)
	if assert.NoError(t, err) {
		assert.False(t, groupCompleted)
	}

	require.NoError(t, backend.InitGroup(groupUUID, []string{task1.UUID, task2.UUID}))

	groupCompleted, err = backend.GroupCompleted(groupUUID, groupTaskCount)
	if assert.NoError(t, err) {
		assert.False(t, groupCompleted)
	}

	require.NoError(t, backend.SetStatePending(task1))
	require.NoError(t, backend.SetStateStarted(task2))
	groupCompleted, err = backend.GroupCompleted(groupUUID, groupTaskCount)
	if assert.NoError(t, err) {
		assert.False(t, groupCompleted)
	}

	taskResults := []*tasks.TaskResult{new(tasks.TaskResult)}
	require.NoError(t, backend.SetStateSuccess(task1, taskResults))
	require.NoError(t, backend.SetStateSuccess(task2, taskResults))
	groupCompleted, err = backend.GroupCompleted(groupUUID, groupTaskCount)
	if assert.NoError(t, err) {
		assert.True(t, groupCompleted)
	}
}

func TestGetState(t *testing.T) {
	signature := &tasks.Signature{
		UUID:      "testTaskUUID",
		GroupUUID: "testGroupUUID",
	}

	cnf := newConfig(t)

	go func() {
		backend := amqp.New(cnf)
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

	backend := amqp.New(cnf)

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
			require.EqualError(t, err, "No state ready")
			continue
		}

		assert.NoError(t, err)
		if taskState.IsCompleted() {
			break
		}
	}
}

func TestPurgeState(t *testing.T) {
	signature := &tasks.Signature{
		UUID:      "testTaskUUID",
		GroupUUID: "testGroupUUID",
	}

	backend := amqp.New(newConfig(t))

	require.NoError(t, backend.SetStatePending(signature))
	require.NoError(t, backend.SetStateReceived(signature))
	taskState, err := backend.GetState(signature.UUID)
	assert.NotNil(t, taskState)
	assert.NoError(t, err)

	backend.PurgeState(taskState.TaskUUID)
	taskState, err = backend.GetState(signature.UUID)
	assert.Nil(t, taskState)
	assert.Error(t, err)
}

func TestGroupTaskStatesReadOnce(t *testing.T) {
	const (
		groupUUID = "testReadOnceGroupUUID"
		taskCount = 3
		readers   = 8
	)

	backend := amqp.New(newConfig(t))
	require.NoError(t, backend.InitGroup(groupUUID, nil))
	for i := 0; i < taskCount; i++ {
		signature := &tasks.Signature{
			UUID:           fmt.Sprintf("testReadOnceTaskUUID%d", i),
			GroupUUID:      groupUUID,
			GroupTaskCount: taskCount,
		}
		require.NoError(t, backend.SetStateSuccess(signature, nil))
	}

	results := make(chan error, readers)
	for i := 0; i < readers; i++ {
		go func() {
			states, err := backend.GroupTaskStates(groupUUID, taskCount)
			if err == nil && len(states) != taskCount {
				err = fmt.Errorf("unexpected number of states: %d", len(states))
			}
			results <- err
		}()
	}

	succeeded := 0
	for i := 0; i < readers; i++ {
		if err := <-results; err == nil {
			succeeded++
		} else {
			assert.ErrorIs(t, err, amqp.ErrGroupStatesConsumed)
		}
	}
	assert.Equal(t, 1, succeeded, "only one of them has to get the states")

	// The queue is gone
	_, err := backend.GroupTaskStates(groupUUID, taskCount)
	assert.ErrorIs(t, err, amqp.ErrGroupStatesConsumed)
}

// RabbitMQ can return an error if the queue of a group is first declared by several tasks at once
func TestInitGroupCreatesQueue(t *testing.T) {
	const groupUUID = "testInitGroupUUID"

	cnf := newConfig(t)
	backend := amqp.New(cnf)
	require.NoError(t, backend.InitGroup(groupUUID, nil))
	defer func() { assert.NoError(t, backend.PurgeGroupMeta(groupUUID)) }()

	conn, err := amqp091.Dial(cnf.ResultBackend)
	require.NoError(t, err)
	defer conn.Close()
	channel, err := conn.Channel()
	require.NoError(t, err)

	_, err = channel.QueueDeclarePassive(groupUUID, true, true, false, false, nil)
	assert.NoError(t, err, "queue has to exist before tasks of the group finish")
}
