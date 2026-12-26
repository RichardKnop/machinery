package redis

import (
	"bytes"
	"encoding/json"

	"github.com/RichardKnop/machinery/v2/backends/iface"
	"github.com/RichardKnop/machinery/v2/tasks"
)

var (
	_ iface.TaskCanceller = (*Backend)(nil)
	_ iface.TaskCanceller = (*BackendGR)(nil)
)

// replaceScript changes a task state, unless a worker has changed it since it was read
const replaceScript = `
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
return 1`

// cancelledKey returns the key which exists if a task is cancelled
func cancelledKey(taskUUID string) string {
	return "cancelled_" + taskUUID
}

// revoke returns the state to save after cancelling a task, or nil if a worker has received it
func revoke(stored []byte) ([]byte, error) {
	state := new(tasks.TaskState)
	decoder := json.NewDecoder(bytes.NewReader(stored))
	decoder.UseNumber()
	if err := decoder.Decode(state); err != nil {
		return nil, err
	}
	if state.State != tasks.StatePending && state.State != tasks.StateRetry {
		return nil, nil
	}
	state.State = tasks.StateRevoked
	return json.Marshal(state)
}
