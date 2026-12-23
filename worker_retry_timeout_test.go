package machinery_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	backend "github.com/RichardKnop/machinery/v2/backends/eager"
	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	lock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// publishRecorder records the tasks which are sent
type publishRecorder struct {
	brokersiface.Broker
	published []*tasks.Signature
}

func (b *publishRecorder) SetRegisteredTaskNames([]string) {}
func (b *publishRecorder) IsTaskRegistered(string) bool    { return true }
func (b *publishRecorder) AdjustRoutingKey(*tasks.Signature) {
}

func (b *publishRecorder) Publish(_ context.Context, signature *tasks.Signature) error {
	b.published = append(b.published, signature)
	return nil
}

// Messages can contain any RetryTimeout, which must not block the worker
func TestRetryTimeoutLimit(t *testing.T) {
	t.Parallel()

	const year = 365 * 24 * 60 * 60

	for timeout, expected := range map[int]int{
		0:               1,
		60:              89,
		100_000:         121_393, // more than a day
		year:            year,
		math.MaxInt / 2: year,
		math.MaxInt:     year,
		10_000_000_000:  year, // seconds, which do not fit into a time.Duration
	} {
		t.Run(fmt.Sprint(timeout), func(t *testing.T) {
			t.Parallel()

			broker := new(publishRecorder)
			server := machinery.NewServer(&config.Config{}, broker, backend.New(), lock.New())
			require.NoError(t, server.RegisterTask("task", func() error { return errors.New("failed") }))

			done := make(chan error, 1)
			start := time.Now()
			go func() {
				done <- server.NewWorker("worker", 1).Process(&tasks.Signature{
					UUID: "task", Name: "task", RetryCount: 1, RetryTimeout: timeout,
				})
			}()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("The worker is blocked")
			}

			require.Len(t, broker.published, 1)
			assert.Equal(t, expected, broker.published[0].RetryTimeout)
			assert.WithinDuration(t, start.Add(time.Duration(expected)*time.Second), *broker.published[0].ETA, 5*time.Second)
		})
	}
}
