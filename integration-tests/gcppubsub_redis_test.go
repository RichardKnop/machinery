package integration_test

import (
	"context"
	"fmt"
	"testing"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	redisbackend "github.com/RichardKnop/machinery/v2/backends/redis"
	pubsubbroker "github.com/RichardKnop/machinery/v2/brokers/gcppubsub"
	redislock "github.com/RichardKnop/machinery/v2/locks/redis"
)

func createGCPPubSubTopicAndSubscription(t *testing.T, client *pubsub.Client, topicName, subscriptionName string) {
	t.Helper()

	ctx := context.Background()
	project := "projects/" + client.Project()

	// They already exist when running the test several times
	topic := &pubsubpb.Topic{Name: project + "/topics/" + topicName}
	if _, err := client.TopicAdminClient.CreateTopic(ctx, topic); err != nil && status.Code(err) != codes.AlreadyExists {
		t.Fatal(err)
	}
	if _, err := client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:               project + "/subscriptions/" + subscriptionName,
		Topic:              topic.Name,
		AckDeadlineSeconds: 10,
	}); err != nil && status.Code(err) != codes.AlreadyExists {
		t.Fatal(err)
	}
}

func TestGCPPubSubRedis(t *testing.T) {
	const (
		projectID        = "example-project"
		topicName        = "test_topic_queue"
		subscriptionName = "test_subscription_queue"
	)

	redisURL := testenv.Redis(t)

	// Makes the Pub/Sub client connect to the emulator without credentials
	t.Setenv("PUBSUB_EMULATOR_HOST", testenv.PubSub(t))

	pubsubClient, err := pubsub.NewClient(context.Background(), projectID)
	if err != nil {
		t.Fatal(err)
	}

	// Create Cloud Pub/Sub Topic and Subscription
	createGCPPubSubTopicAndSubscription(t, pubsubClient, topicName, subscriptionName)

	// Pub/Sub broker, Redis result backend
	cnf := &config.Config{
		Broker:        fmt.Sprintf("gcppubsub://%s/%s", projectID, subscriptionName),
		DefaultQueue:  topicName,
		ResultBackend: fmt.Sprintf("redis://%v", redisURL),
		GCPPubSub: &config.GCPPubSubConfig{
			Client: pubsubClient,
		},
	}

	broker, err := pubsubbroker.New(cnf, projectID, subscriptionName)
	if err != nil {
		t.Fatal(err)
	}
	backend := redisbackend.New(cnf, redisURL, "", "", "", 0)
	lock := redislock.New(cnf, []string{redisURL}, 0, 3)
	server := testSetup(cnf, broker, backend, lock)

	worker := server.NewWorker("test_worker", 0)
	defer worker.Quit()
	go worker.Launch()
	testAll(server, t)
}
