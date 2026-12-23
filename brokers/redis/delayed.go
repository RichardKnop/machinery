package redis

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/tasks"
)

const (
	// moveScript moves a delayed task to its queue, unless another worker did it already. The task
	// is added first, as Redis does not undo changes if a command fails, for example because its
	// memory is full.
	moveScript = `
if not redis.call('ZSCORE', KEYS[1], ARGV[1]) then return 0 end
redis.call('RPUSH', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[1], ARGV[1])
return 1`

	// postponeScript changes when a delayed task is due, unless another worker did it already
	postponeScript = `
local due = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not due or tonumber(due) > tonumber(ARGV[2]) then return 0 end
redis.call('ZADD', KEYS[1], ARGV[3], ARGV[1])
return 1`

	pushScript   = `return redis.call('RPUSH', KEYS[1], ARGV[1])`
	removeScript = `return redis.call('ZREM', KEYS[1], ARGV[1])`

	// claimPeriod is how long other workers leave a delayed task to the worker moving it, if it
	// cannot be moved in one step. If that worker fails, another one moves the task after that.
	claimPeriod = time.Minute

	// failurePeriod is how long to wait after failing to move a delayed task, so that it does not
	// block the others
	failurePeriod = 5 * time.Second
)

// evalFunc runs one of the scripts above, and returns the number it returns
type evalFunc func(script string, keys []string, args ...any) (int64, error)

// moveDelayedTask moves a task which is due from the delayed tasks to its queue. The task is never
// lost, whichever step fails.
func moveDelayedTask(eval evalFunc, delayedKey string, task []byte, adjustRoutingKey func(*tasks.Signature)) error {
	signature := new(tasks.Signature)
	decoder := json.NewDecoder(bytes.NewReader(task))
	decoder.UseNumber()
	if err := decoder.Decode(signature); err != nil {
		log.Error("Failed to read a delayed task", "error", errs.NewErrCouldNotUnmarshalTaskSignature(task, err))
		_, err := eval(removeScript, []string{delayedKey}, task)
		return err
	}
	adjustRoutingKey(signature)

	postpone := func(period time.Duration) (int64, error) {
		now := time.Now()
		return eval(postponeScript, []string{delayedKey}, task, now.UnixNano(), now.Add(period).UnixNano())
	}

	_, err := eval(moveScript, []string{delayedKey, signature.RoutingKey}, task)
	if err != nil && strings.Contains(err.Error(), "CROSSSLOT") {
		// Redis Cluster cannot change both keys in one step
		var claimed int64
		claimed, err = postpone(claimPeriod)
		if err == nil && claimed == 0 {
			return nil // by another worker
		}
		if err == nil {
			_, err = eval(pushScript, []string{signature.RoutingKey}, task)
		}
		if err == nil {
			_, err = eval(removeScript, []string{delayedKey}, task)
		}
	} else if err != nil {
		if _, postponeErr := postpone(failurePeriod); postponeErr != nil {
			err = errors.Join(err, postponeErr)
		}
	}
	if err != nil {
		return fmt.Errorf("Move task %s to the queue error: %w", signature.UUID, err)
	}
	return nil
}
