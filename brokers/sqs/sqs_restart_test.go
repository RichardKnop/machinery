package sqs_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	eagerbck "github.com/RichardKnop/machinery/v2/backends/eager"
	sqsiface "github.com/RichardKnop/machinery/v2/brokers/iface/sqs"
	"github.com/RichardKnop/machinery/v2/brokers/sqs"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

const testTimeout = 5 * time.Second

// fakeQueue is an in-memory queue which supports long polling
type fakeQueue struct {
	sqsiface.API

	messages    chan string
	pollers     atomic.Int32
	maxPollers  atomic.Int32
	heartbeats  atomic.Int32
	pollTimeout time.Duration
}

func newFakeQueue(names ...string) *fakeQueue {
	q := &fakeQueue{messages: make(chan string, 100), pollTimeout: 20 * time.Millisecond}
	q.send(names...)
	return q
}

func (q *fakeQueue) send(names ...string) {
	for _, name := range names {
		q.messages <- name
	}
}

func (q *fakeQueue) ReceiveMessage(_ context.Context, _ *awssqs.ReceiveMessageInput, _ ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error) {
	pollers := q.pollers.Add(1)
	defer q.pollers.Add(-1)
	for {
		seen := q.maxPollers.Load()
		if pollers <= seen || q.maxPollers.CompareAndSwap(seen, pollers) {
			break
		}
	}

	select {
	case name := <-q.messages:
		return &awssqs.ReceiveMessageOutput{Messages: []types.Message{{
			Body:          aws.String(fmt.Sprintf(`{"Name": %q}`, name)),
			ReceiptHandle: aws.String(name),
		}}}, nil
	case <-time.After(q.pollTimeout):
		return &awssqs.ReceiveMessageOutput{}, nil
	}
}

func (q *fakeQueue) DeleteMessage(context.Context, *awssqs.DeleteMessageInput, ...func(*awssqs.Options)) (*awssqs.DeleteMessageOutput, error) {
	return &awssqs.DeleteMessageOutput{}, nil
}

func (q *fakeQueue) ChangeMessageVisibility(_ context.Context, input *awssqs.ChangeMessageVisibilityInput, _ ...func(*awssqs.Options)) (*awssqs.ChangeMessageVisibilityOutput, error) {
	if input.VisibilityTimeout == 0 {
		q.send(*input.ReceiptHandle)
	} else {
		q.heartbeats.Add(1)
	}
	return &awssqs.ChangeMessageVisibilityOutput{}, nil
}

// launchWorker starts a worker, which restarts consuming after errors. The returned
// channels receive its restarts, and its result once it stops.
func launchWorker(t *testing.T, queue *fakeQueue, concurrency int, heartbeat bool, task func() error) (worker *machinery.Worker, restarts <-chan error, stopped <-chan error) {
	t.Helper()

	cnf := sqs.NewTestConfig()
	cnf.NoUnixSignals = true
	cnf.SQS.Client = queue
	cnf.SQS.VisibilityHeartBeat = heartbeat
	cnf.SQS.VisibilityTimeout = aws.Int(1)

	server := machinery.NewServer(cnf, sqs.NewTestBroker(cnf), eagerbck.New(), eagerlock.New())
	require.NoError(t, server.RegisterTask("registered", task))

	worker = server.NewWorker("test", concurrency)
	errs := make(chan error, 100)
	worker.SetErrorHandler(func(err error) { errs <- err })
	result := make(chan error, 1)
	worker.LaunchAsync(result)

	return worker, errs, result
}

func requireQuit(t *testing.T, worker *machinery.Worker, stopped <-chan error) {
	t.Helper()

	require.NoError(t, quit(t, worker, stopped))
}

// quit returns the error the worker stopped with
func quit(t *testing.T, worker *machinery.Worker, stopped <-chan error) error {
	t.Helper()

	done := make(chan struct{})
	go func() {
		defer close(done)
		worker.Quit()
	}()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("worker did not quit in time")
	}
	select {
	case err := <-stopped:
		return err
	case <-time.After(testTimeout):
		t.Fatal("worker did not stop consuming in time")
	}
	return nil
}

func requireReceive[T any](t *testing.T, c <-chan T, what string) {
	t.Helper()

	select {
	case <-c:
	case <-time.After(testTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestRestartAfterError(t *testing.T) {
	t.Parallel()

	for _, concurrency := range []int{0, 1, 3} {
		t.Run(fmt.Sprintf("concurrency %d", concurrency), func(t *testing.T) {
			queue := newFakeQueue()
			processed := make(chan struct{}, 100)
			worker, restarts, stopped := launchWorker(t, queue, concurrency, false, func() error {
				processed <- struct{}{}
				return nil
			})

			const rounds = 5
			for i := 0; i < rounds; i++ {
				queue.send("unknown")
				requireReceive(t, restarts, "restart")
			}

			// Wait until it is polling again, then make sure that no message goes missing
			require.Eventually(t, func() bool { return queue.pollers.Load() > 0 }, testTimeout, time.Millisecond)
			for i := 0; i < 20; i++ {
				queue.send("registered")
				requireReceive(t, processed, "task to be processed")
			}
			assert.EqualValues(t, 1, queue.maxPollers.Load(), "receivers running at the same time")

			requireQuit(t, worker, stopped)
			assert.Zero(t, queue.pollers.Load(), "receivers running after quitting")
		})
	}
}

func TestQuitAfterSimultaneousErrors(t *testing.T) {
	t.Parallel()

	queue := newFakeQueue("unknown", "unknown", "unknown", "unknown", "unknown", "unknown")
	worker, restarts, stopped := launchWorker(t, queue, 3, false, func() error { return nil })

	requireReceive(t, restarts, "restart")
	require.Eventually(t, func() bool { return len(queue.messages) == 0 }, testTimeout, time.Millisecond)

	// The error of a task failing while quitting is returned, it depends on timing if there is one
	if err := quit(t, worker, stopped); err != nil {
		require.EqualError(t, err, "task unknown is not registered")
	}
}

func TestQuitReleasesLateMessages(t *testing.T) {
	t.Parallel()

	queue := newFakeQueue()
	queue.pollTimeout = testTimeout
	worker, _, stopped := launchWorker(t, queue, 1, false, func() error {
		t.Error("task must not be processed after quitting")
		return nil
	})
	require.Eventually(t, func() bool { return queue.pollers.Load() > 0 }, testTimeout, time.Millisecond)

	quit := make(chan struct{})
	go func() {
		defer close(quit)
		worker.Quit()
	}()
	time.Sleep(50 * time.Millisecond) // let it stop consuming, while a request is in progress
	queue.send("registered")

	requireReceive(t, quit, "worker to quit")
	requireReceive(t, stopped, "worker to stop consuming")
	assert.Len(t, queue.messages, 1, "message has to be back in the queue")
}

func TestQuitKeepsHeartbeatOfRunningTasks(t *testing.T) {
	t.Parallel()

	const running = 4

	started := make(chan struct{}, running)
	release := make(chan struct{})
	queue := newFakeQueue("registered", "registered", "registered", "registered")
	worker, _, stopped := launchWorker(t, queue, running+1, true, func() error {
		started <- struct{}{}
		<-release
		return nil
	})
	for i := 0; i < running; i++ {
		requireReceive(t, started, "task to start")
	}

	quit := make(chan struct{})
	go func() {
		defer close(quit)
		worker.Quit()
	}()
	requireReceive(t, stopped, "worker to stop consuming")

	// Tasks are still running, their messages must not become visible to other workers
	before := queue.heartbeats.Load()
	assert.Eventually(t, func() bool { return queue.heartbeats.Load() >= before+running }, testTimeout, 10*time.Millisecond)

	close(release)
	requireReceive(t, quit, "worker to quit")
}
