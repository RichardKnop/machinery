package integration_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"
)

func TestTaskStates(t *testing.T) {
	for name, newBackend := range allBackends {
		t.Run(name, func(t *testing.T) {
			backend, err := newBackend(t, &config.Config{
				ResultsExpireIn: 3600,
				AMQP:            &config.AMQPConfig{Exchange: "states_exchange", ExchangeType: "direct"},
			})
			require.NoError(t, err)
			signature := &tasks.Signature{UUID: "task_" + uuid.NewString(), Name: "name"}

			assertState := func(expected string) *tasks.TaskState {
				t.Helper()

				state, err := backend.GetState(signature.UUID)
				require.NoError(t, err)
				assert.Equal(t, expected, state.State)
				assert.Equal(t, signature.UUID, state.TaskUUID)
				return state
			}

			require.NoError(t, backend.SetStatePending(signature))
			assert.Equal(t, "name", assertState(tasks.StatePending).TaskName)
			require.NoError(t, backend.SetStateReceived(signature))
			assertState(tasks.StateReceived)
			require.NoError(t, backend.SetStateStarted(signature))
			assertState(tasks.StateStarted)

			require.NoError(t, backend.SetStateRetry(signature))
			state := assertState(tasks.StateRetry)
			assert.False(t, state.IsCompleted(), "A task being retried is not completed")
			require.NoError(t, backend.SetStateReceived(signature))
			assertState(tasks.StateReceived)

			require.NoError(t, backend.SetStateFailure(signature, "failed"))
			assert.Equal(t, "failed", assertState(tasks.StateFailure).Error)

			require.NoError(t, backend.PurgeState(signature.UUID))
			_, err = backend.GetState(signature.UUID)
			assert.Error(t, err, "The state was not deleted")
		})
	}
}
