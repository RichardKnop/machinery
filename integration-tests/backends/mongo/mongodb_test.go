package mongo_test

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/backends/iface"
	"github.com/RichardKnop/machinery/v2/backends/mongo"
	"github.com/RichardKnop/machinery/v2/backends/result"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	groupUUID = "123456"
	taskUUIDs = []string{"1", "2", "3"}
)

func newBackend(t *testing.T) (iface.Backend, error) {
	cnf := &config.Config{
		ResultBackend:   testenv.MongoDB(t),
		ResultsExpireIn: 30,
	}
	backend, err := mongo.New(cnf)
	if err != nil {
		return nil, err
	}

	backend.PurgeGroupMeta(groupUUID)
	for _, taskUUID := range taskUUIDs {
		backend.PurgeState(taskUUID)
	}

	if err := backend.InitGroup(groupUUID, taskUUIDs); err != nil {
		return nil, err
	}
	return backend, nil
}

func TestNew(t *testing.T) {
	backend, err := newBackend(t)
	if assert.NoError(t, err) {
		assert.NotNil(t, backend)
	}
}

func TestSetStatePending(t *testing.T) {
	backend, err := newBackend(t)
	if err != nil {
		t.Fatal(err)
	}

	err = backend.SetStatePending(&tasks.Signature{
		UUID: taskUUIDs[0],
	})
	if assert.NoError(t, err) {
		taskState, err := backend.GetState(taskUUIDs[0])
		if assert.NoError(t, err) {
			assert.Equal(t, tasks.StatePending, taskState.State, "Not StatePending")
		}
	}
}

func TestSetStateReceived(t *testing.T) {
	backend, err := newBackend(t)
	if err != nil {
		t.Fatal(err)
	}

	err = backend.SetStateReceived(&tasks.Signature{
		UUID: taskUUIDs[0],
	})
	if assert.NoError(t, err) {
		taskState, err := backend.GetState(taskUUIDs[0])
		if assert.NoError(t, err) {
			assert.Equal(t, tasks.StateReceived, taskState.State, "Not StateReceived")
		}
	}
}

func TestSetStateStarted(t *testing.T) {
	backend, err := newBackend(t)
	if err != nil {
		t.Fatal(err)
	}

	err = backend.SetStateStarted(&tasks.Signature{
		UUID: taskUUIDs[0],
	})
	if assert.NoError(t, err) {
		taskState, err := backend.GetState(taskUUIDs[0])
		if assert.NoError(t, err) {
			assert.Equal(t, tasks.StateStarted, taskState.State, "Not StateStarted")
		}
	}
}

func TestSetStateSuccess(t *testing.T) {
	resultType := "float64"
	resultValue := float64(88.5)

	backend, err := newBackend(t)
	if err != nil {
		t.Fatal(err)
	}

	signature := &tasks.Signature{
		UUID: taskUUIDs[0],
	}
	taskResults := []*tasks.TaskResult{
		{
			Type:  resultType,
			Value: resultValue,
		},
	}
	err = backend.SetStateSuccess(signature, taskResults)
	assert.NoError(t, err)

	taskState, err := backend.GetState(taskUUIDs[0])
	assert.NoError(t, err)
	assert.Equal(t, tasks.StateSuccess, taskState.State, "Not StateSuccess")
	assert.Equal(t, resultType, taskState.Results[0].Type, "Wrong result type")
	assert.Equal(t, float64(resultValue), taskState.Results[0].Value.(float64), "Wrong result value")
}

func TestSetStateFailure(t *testing.T) {
	failString := "Fail is ok"

	backend, err := newBackend(t)
	if err != nil {
		t.Fatal(err)
	}

	signature := &tasks.Signature{
		UUID: taskUUIDs[0],
	}
	err = backend.SetStateFailure(signature, failString)
	assert.NoError(t, err)

	taskState, err := backend.GetState(taskUUIDs[0])
	assert.NoError(t, err)
	assert.Equal(t, tasks.StateFailure, taskState.State, "Not StateSuccess")
	assert.Equal(t, failString, taskState.Error, "Wrong fail error")
}

func TestGroupCompleted(t *testing.T) {
	backend, err := newBackend(t)
	if err != nil {
		t.Fatal(err)
	}
	taskResultsState := make(map[string]string)

	isCompleted, err := backend.GroupCompleted(groupUUID, len(taskUUIDs))
	if assert.NoError(t, err) {
		assert.False(t, isCompleted, "Actually group is not completed")
	}

	signature := &tasks.Signature{
		UUID: taskUUIDs[0],
	}
	err = backend.SetStateFailure(signature, "Fail is ok")
	assert.NoError(t, err)
	taskResultsState[taskUUIDs[0]] = tasks.StateFailure

	signature = &tasks.Signature{
		UUID: taskUUIDs[1],
	}
	taskResults := []*tasks.TaskResult{
		{
			Type:  "string",
			Value: "Result ok",
		},
	}
	err = backend.SetStateSuccess(signature, taskResults)
	assert.NoError(t, err)
	taskResultsState[taskUUIDs[1]] = tasks.StateSuccess

	signature = &tasks.Signature{
		UUID: taskUUIDs[2],
	}
	err = backend.SetStateSuccess(signature, taskResults)
	assert.NoError(t, err)
	taskResultsState[taskUUIDs[2]] = tasks.StateSuccess

	isCompleted, err = backend.GroupCompleted(groupUUID, len(taskUUIDs))
	if assert.NoError(t, err) {
		assert.True(t, isCompleted, "Actually group is completed")
	}

	taskStates, err := backend.GroupTaskStates(groupUUID, len(taskUUIDs))
	assert.NoError(t, err)

	assert.Equal(t, len(taskStates), len(taskUUIDs), "Wrong len tasksStates")
	for _, taskState := range taskStates {
		assert.Equal(
			t,
			taskResultsState[taskState.TaskUUID],
			taskState.State,
			"Wrong state on", taskState.TaskUUID,
		)
	}
}

func TestGroupStates(t *testing.T) {
	backend, err := newBackend(t)
	if err != nil {
		t.Fatal(err)
	}

	taskStates, err := backend.GroupTaskStates(groupUUID, len(taskUUIDs))
	assert.NoError(t, err)
	for i, taskState := range taskStates {
		assert.Equal(t, taskUUIDs[i], taskState.TaskUUID)
	}
}

func TestResultTypes(t *testing.T) {
	backend, err := newBackend(t)
	require.NoError(t, err)

	for _, value := range []interface{}{
		true, "text", "null", `{"b": 1, "a": [12345678901234567890]}`, `{"a": 1} text`,
		int(-1), int8(-8), int16(-16), int32(-32), int64(math.MinInt64),
		uint(1), uint8(8), uint16(16), uint32(math.MaxUint32), uint64(math.MaxInt64),
		float32(0.5), float64(0.25),
		[]bool{true, false}, []string{"a", "b"},
		[]int{-1, 1}, []int8{-8, 8}, []int16{-16, 16}, []int32{-32, 32}, []int64{math.MinInt64, 64},
		[]uint{1}, []byte{0, 1, 255}, []byte{}, []uint16{16}, []uint32{math.MaxUint32}, []uint64{math.MaxInt64},
		[]float32{0.5}, []float64{0.25},
	} {
		typeName := reflect.TypeOf(value).String()
		t.Run(typeName, func(t *testing.T) {
			signature := &tasks.Signature{UUID: taskUUIDs[0]}
			require.NoError(t, backend.SetStateSuccess(signature, []*tasks.TaskResult{{Type: typeName, Value: value}}))

			values, err := result.NewAsyncResult(signature, backend).Get(time.Millisecond)
			if assert.NoError(t, err) && assert.Len(t, values, 1) {
				assert.Equal(t, value, values[0].Interface())
			}

			// Results of groups are read separately
			states, err := backend.GroupTaskStates(groupUUID, len(taskUUIDs))
			if assert.NoError(t, err) && assert.Len(t, states, 1) {
				values, err = tasks.ReflectTaskResults(states[0].Results)
				if assert.NoError(t, err) && assert.Len(t, values, 1) {
					assert.Equal(t, value, values[0].Interface())
				}
			}
		})
	}
}
