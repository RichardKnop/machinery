package amqp

import (
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"

	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"
)

type failingProcessor struct {
	doNothingProcessor
	err error
}

func (p failingProcessor) Process(*tasks.Signature) error { return p.err }

// acknowledger records how a message was acknowledged
type acknowledger struct{ calls []string }

func (a *acknowledger) Ack(uint64, bool) error {
	a.calls = append(a.calls, "ack")
	return nil
}

func (a *acknowledger) Nack(_ uint64, _, requeue bool) error {
	if requeue {
		a.calls = append(a.calls, "requeue")
	} else {
		a.calls = append(a.calls, "nack")
	}
	return nil
}

func (a *acknowledger) Reject(tag uint64, requeue bool) error { return a.Nack(tag, false, requeue) }

func TestRequeueAfterErrors(t *testing.T) {
	t.Parallel()

	failure := errors.New("failed")
	for name, tc := range map[string]struct {
		err      error
		stopped  bool
		expected string
		minWait  time.Duration
	}{
		"requeue":               {err: errs.NewErrRequeueTask(failure), expected: "requeue", minWait: requeuePause},
		"requeue when stopping": {err: errs.NewErrRequeueTask(failure), stopped: true, expected: "requeue"},
		"other error":           {err: failure, expected: "ack"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			broker := New(&config.Config{}).(*Broker)
			broker.SetRegisteredTaskNames([]string{"task"})
			if tc.stopped {
				broker.StopConsuming()
			}

			acks := new(acknowledger)
			start := time.Now()
			err := broker.consumeOne(amqp.Delivery{Acknowledger: acks, Body: []byte(`{"Name": "task"}`)}, failingProcessor{err: tc.err}, true)
			assert.ErrorIs(t, err, failure)
			assert.Equal(t, []string{tc.expected}, acks.calls)
			assert.GreaterOrEqual(t, time.Since(start), tc.minWait)
			if tc.minWait == 0 {
				assert.Less(t, time.Since(start), requeuePause)
			}
		})
	}
}
