package machinery_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func TestMaxRecoveries(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		redis      *config.RedisConfig
		recoveries int
		runs       bool
	}{
		"never recovered":   {redis: &config.RedisConfig{}, runs: true},
		"default":           {redis: &config.RedisConfig{}, recoveries: 3, runs: true},
		"more than default": {redis: &config.RedisConfig{}, recoveries: 4},
		"no Redis settings": {recoveries: 4},
		"custom":            {redis: &config.RedisConfig{MaxRecoveries: 1}, recoveries: 1, runs: true},
		"more than custom":  {redis: &config.RedisConfig{MaxRecoveries: 1}, recoveries: 2},
		"without a limit":   {redis: &config.RedisConfig{MaxRecoveries: -1}, recoveries: 100, runs: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			broker := new(publishRecorder)
			server := machinery.NewServer(&config.Config{Redis: tc.redis}, broker, eagerbackend.New(), eagerlock.New())
			ran := false
			require.NoError(t, server.RegisterTask("task", func() error {
				ran = true
				return nil
			}))
			worker := server.NewWorker("worker", 1)
			var handled error
			worker.SetErrorHandler(func(err error) { handled = err })

			require.NoError(t, worker.Process(&tasks.Signature{
				UUID: "id", Name: "task", Recoveries: tc.recoveries, RetryCount: 5,
				OnError: []*tasks.Signature{{Name: "callback"}},
			}))
			assert.Equal(t, tc.runs, ran)
			state, err := server.GetBackend().GetState("id")
			require.NoError(t, err)
			if tc.runs {
				assert.Equal(t, tasks.StateSuccess, state.State)
				assert.Empty(t, broker.published)
				return
			}
			assert.Equal(t, tasks.StateFailure, state.State)
			assert.Equal(t, tasks.ErrTooManyRecoveries.Error(), state.Error)
			assert.ErrorIs(t, handled, tasks.ErrTooManyRecoveries)
			require.Len(t, broker.published, 1, "Only the error callback has to be sent")
			assert.Equal(t, "callback", broker.published[0].Name)
		})
	}
}

func TestTooManyRecoveriesDuringBackendOutage(t *testing.T) {
	t.Parallel()

	backend := &failingBackend{Backend: eagerbackend.New(), state: tasks.StateFailure}
	server := machinery.NewServer(&config.Config{}, new(publishRecorder), backend, eagerlock.New())
	require.NoError(t, server.RegisterTask("task", func() error { return nil }))
	err := server.NewWorker("worker", 1).Process(&tasks.Signature{UUID: "id", Name: "task", Recoveries: 4})
	assert.ErrorIs(t, err, errUnavailable)
	assert.True(t, errs.IsRequeueTask(err), "The failure would be lost")
}

func TestRetriesResetRecoveries(t *testing.T) {
	t.Parallel()

	for name, taskErr := range map[string]error{
		"retry":       errors.New("failed"),
		"retry later": tasks.NewErrRetryTaskLater("later", 0),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			broker := new(publishRecorder)
			server := machinery.NewServer(&config.Config{}, broker, eagerbackend.New(), eagerlock.New())
			require.NoError(t, server.RegisterTask("task", func() error { return taskErr }))
			require.NoError(t, server.NewWorker("worker", 1).Process(&tasks.Signature{UUID: "id", Name: "task", RetryCount: 1, Recoveries: 3}))
			require.Len(t, broker.published, 1)
			assert.Zero(t, broker.published[0].Recoveries)

			message, err := json.Marshal(broker.published[0])
			require.NoError(t, err)
			assert.NotContains(t, string(message), "Recoveries", "Messages must only change if it is needed")
		})
	}
}
