package gcppubsub_test

import (
	"context"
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
	return machinery.NewServer(cnf, broker, eagerbackend.New(), eagerlock.New())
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
