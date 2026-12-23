package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"cloud.google.com/go/pubsub"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	redisbackend "github.com/RichardKnop/machinery/v2/backends/redis"
	pubsubbroker "github.com/RichardKnop/machinery/v2/brokers/gcppubsub"
	redislock "github.com/RichardKnop/machinery/v2/locks/redis"
)

func createGCPPubSubTopicAndSubscription(cli *pubsub.Client, topicName, subscriptionName string) {
	ctx := context.Background()

	var topic *pubsub.Topic

	topic = cli.Topic(topicName)
	topicExists, err := topic.Exists(ctx)
	if err != nil {
		panic(err)
	}

	if !topicExists {
		topic, err = cli.CreateTopic(ctx, topicName)
		if err != nil {
			panic(err)
		}
	}

	var sub *pubsub.Subscription

	sub = cli.Subscription(subscriptionName)
	subExists, err := sub.Exists(ctx)
	if err != nil {
		panic(err)
	}

	if !subExists {
		_, err = cli.CreateSubscription(ctx, subscriptionName, pubsub.SubscriptionConfig{
			Topic:       topic,
			AckDeadline: 10 * time.Second,
		})
		if err != nil {
			panic(err)
		}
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
	createGCPPubSubTopicAndSubscription(pubsubClient, topicName, subscriptionName)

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
