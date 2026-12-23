package gcppubsub_test

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	"github.com/RichardKnop/machinery/v2/brokers/gcppubsub"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func newServer(t *testing.T) *machinery.Server {
	t.Helper()

	server, _ := newServerWithFake(t)
	return server
}

func newServerWithFake(t *testing.T) (*machinery.Server, *pstest.Server) {
	t.Helper()

	fake := pstest.NewServer()
	t.Cleanup(func() { fake.Close() })
	conn, err := grpc.NewClient(fake.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	client, err := pubsub.NewClient(context.Background(), "project", option.WithGRPCConn(conn))
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })

	ctx := context.Background()
	topic, err := client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: "projects/project/topics/queue"})
	require.NoError(t, err)
	_, err = client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:  "projects/project/subscriptions/subscription",
		Topic: topic.Name,
	})
	require.NoError(t, err)

	cnf := &config.Config{DefaultQueue: "queue", NoUnixSignals: true, GCPPubSub: &config.GCPPubSubConfig{Client: client}}
	broker, err := gcppubsub.New(cnf, "project", "subscription")
	require.NoError(t, err)
	return machinery.NewServer(cnf, broker, eagerbackend.New(), eagerlock.New()), fake
}

func TestQuitWaitsForTasksOfAllWorkers(t *testing.T) {
	t.Parallel()

	server := newServer(t)
	started, finish := make(chan struct{}), make(chan struct{})
	require.NoError(t, server.RegisterTask("task", func() error {
		close(started)
		<-finish
		return nil
	}))

	stopped := make(chan error, 2)
	workers := []*machinery.Worker{server.NewWorker("worker1", 1), server.NewWorker("worker2", 1)}
	for _, worker := range workers {
		worker.LaunchAsync(stopped)
	}
	_, err := server.SendTask(&tasks.Signature{Name: "task"})
	require.NoError(t, err)
	<-started

	quit := make(chan struct{}, len(workers))
	for _, worker := range workers {
		go func() {
			worker.Quit()
			quit <- struct{}{}
		}()
	}
	select {
	case <-quit:
		t.Error("Quit returned while a task was running")
	case <-time.After(200 * time.Millisecond):
	}

	close(finish)
	for range workers {
		select {
		case <-quit:
		case <-time.After(10 * time.Second):
			t.Fatal("Quit did not return")
		}
		assert.NoError(t, <-stopped)
	}
}

func TestQuitBeforeLaunch(t *testing.T) {
	t.Parallel()

	worker := newServer(t).NewWorker("worker", 1)
	worker.Quit()
	assert.NoError(t, worker.Launch())
}

func TestTopicAndSubscriptionHaveToExist(t *testing.T) {
	t.Parallel()

	cnf := newServer(t).GetConfig()

	_, err := gcppubsub.New(cnf, "project", "missing")
	assert.EqualError(t, err, "subscription does not exist, instead got missing")

	cnf.DefaultQueue = "missing"
	_, err = gcppubsub.New(cnf, "project", "subscription")
	assert.EqualError(t, err, "topic does not exist, instead got missing")
}

func TestInvalidMessages(t *testing.T) {
	t.Parallel()

	for name, data := range map[string]string{
		"empty":          "",
		"not JSON":       "invalid",
		"invalid field":  `{"Name": "task", "RetryCount": "invalid"}`,
		"not registered": `{"Name": "unknown"}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server, fake := newServerWithFake(t)
			var runs atomic.Int32
			require.NoError(t, server.RegisterTask("task", func() error {
				runs.Add(1)
				return nil
			}))
			worker := server.NewWorker("worker", 1)
			stopped := make(chan error, 1)
			worker.LaunchAsync(stopped)

			// Messages without data need an attribute
			id := fake.Publish("projects/project/topics/queue", []byte(data), map[string]string{"key": "value"})
			assert.Eventually(t, func() bool {
				// Rejecting a message sets its deadline to 0
				return slices.ContainsFunc(fake.Message(id).Modacks, func(m pstest.Modack) bool { return m.AckDeadline == 0 })
			}, 10*time.Second, 10*time.Millisecond, "The message was not rejected")
			worker.Quit()
			worker.Quit()
			assert.NoError(t, <-stopped)

			assert.Zero(t, fake.Message(id).Acks)
			assert.Zero(t, runs.Load(), "The task was run")
		})
	}
}

func TestConcurrencyLimit(t *testing.T) {
	t.Parallel()

	const taskCount, concurrency = 8, 2

	server := newServer(t)
	started, finish := make(chan struct{}, taskCount), make(chan struct{})
	require.NoError(t, server.RegisterTask("task", func() error {
		started <- struct{}{}
		<-finish
		return nil
	}))
	for range taskCount {
		_, err := server.SendTask(&tasks.Signature{Name: "task"})
		require.NoError(t, err)
	}

	worker := server.NewWorker("worker", concurrency)
	stopped := make(chan error, 1)
	worker.LaunchAsync(stopped)
	for range concurrency {
		receiveStart(t, started)
	}
	time.Sleep(200 * time.Millisecond) // for tasks started too early
	assert.Empty(t, started)

	close(finish)
	for range taskCount - concurrency {
		receiveStart(t, started)
	}
	worker.Quit()
	assert.NoError(t, <-stopped)
}

func receiveStart(t *testing.T, started <-chan struct{}) {
	t.Helper()

	select {
	case <-started:
	case <-time.After(20 * time.Second):
		t.Fatal("The task was not started")
	}
}

func TestDelayedTasks(t *testing.T) {
	t.Parallel()

	for name, maxExtension := range map[string]time.Duration{
		"held once":       0,
		"returned before": time.Second, // held for half of it
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			const delay = 1300 * time.Millisecond

			server, fake := newServerWithFake(t)
			server.GetBroker().(*gcppubsub.Broker).MaxExtension = maxExtension
			delayed, other := make(chan time.Time, 10), make(chan struct{}, 10)
			require.NoError(t, server.RegisterTasks(map[string]interface{}{
				"delayed": func() error { delayed <- time.Now(); return nil },
				"other":   func() error { other <- struct{}{}; return nil },
			}))
			worker := server.NewWorker("worker", 1)
			stopped := make(chan error, 1)
			worker.LaunchAsync(stopped)

			start := time.Now()
			eta := start.UTC().Add(delay)
			_, err := server.SendTask(&tasks.Signature{Name: "delayed", ETA: &eta})
			require.NoError(t, err)
			assert.Less(t, time.Since(start), delay/2, "Sending waited for the ETA")

			// It does not use the only slot while waiting
			_, err = server.SendTask(&tasks.Signature{Name: "other"})
			require.NoError(t, err)
			receiveStart(t, other)
			assert.Empty(t, delayed)

			select {
			case ran := <-delayed:
				assert.False(t, ran.Before(eta), "The task was run before its ETA")
			case <-time.After(20 * time.Second):
				t.Fatal("The delayed task was not run")
			}
			time.Sleep(200 * time.Millisecond) // for tasks run again
			worker.Quit()
			assert.NoError(t, <-stopped)
			assert.Empty(t, delayed)
			for _, message := range fake.Messages() {
				assert.Equal(t, 1, message.Acks)
			}
		})
	}
}

func TestQuitReturnsWaitingMessages(t *testing.T) {
	t.Parallel()

	server, fake := newServerWithFake(t)
	started, finish := make(chan struct{}, 10), make(chan struct{})
	require.NoError(t, server.RegisterTask("task", func() error {
		started <- struct{}{}
		<-finish
		return nil
	}))
	eta := time.Now().UTC().Add(time.Hour)
	for _, signature := range []*tasks.Signature{{Name: "task"}, {Name: "task"}, {Name: "task", ETA: &eta}} {
		_, err := server.SendTask(signature)
		require.NoError(t, err)
	}

	worker := server.NewWorker("worker", 1)
	stopped := make(chan error, 1)
	worker.LaunchAsync(stopped)
	receiveStart(t, started)
	assert.Eventually(t, func() bool {
		return !slices.ContainsFunc(fake.Messages(), func(m *pstest.Message) bool { return m.Deliveries == 0 })
	}, 10*time.Second, 10*time.Millisecond, "All messages are received")

	quit := make(chan struct{})
	go func() {
		worker.Quit()
		close(quit)
	}()
	time.Sleep(100 * time.Millisecond)
	close(finish)
	select {
	case <-quit:
	case <-time.After(10 * time.Second):
		t.Fatal("Quit waited for messages which were not started")
	}
	assert.NoError(t, <-stopped)

	assert.Empty(t, started, "A task was started after quitting")
	acks, rejected := 0, 0
	for _, message := range fake.Messages() {
		acks += message.Acks
		if slices.ContainsFunc(message.Modacks, func(m pstest.Modack) bool { return m.AckDeadline == 0 }) {
			rejected++
		}
	}
	assert.Equal(t, 1, acks)
	assert.Equal(t, 2, rejected, "Waiting messages have to be available to other workers")
}
