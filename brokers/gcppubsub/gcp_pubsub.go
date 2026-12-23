package gcppubsub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/RichardKnop/machinery/v2/brokers/iface"
	"github.com/RichardKnop/machinery/v2/common"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/tasks"
)

// minAckDeadline is the shortest time Pub/Sub waits for a message to be acknowledged
const minAckDeadline = 10 * time.Second

// Broker represents an Google Cloud Pub/Sub broker
type Broker struct {
	common.Broker

	service          *pubsub.Client
	subscriptionName string
	MaxExtension     time.Duration

	consumingMu sync.RWMutex // read locked while consuming, there can be several workers
}

// New creates new Broker instance
func New(cnf *config.Config, projectID, subscriptionName string) (iface.Broker, error) {
	b := &Broker{Broker: common.NewBroker(cnf)}
	b.subscriptionName = subscriptionName

	ctx := context.Background()

	if cnf.GCPPubSub != nil {
		b.MaxExtension = cnf.GCPPubSub.MaxExtension
	}

	if cnf.GCPPubSub != nil && cnf.GCPPubSub.Client != nil {
		b.service = cnf.GCPPubSub.Client
	} else {
		pubsubClient, err := pubsub.NewClient(ctx, projectID)
		if err != nil {
			return nil, err
		}
		b.service = pubsubClient
		cnf.GCPPubSub = &config.GCPPubSubConfig{
			Client: pubsubClient,
		}
	}

	// Validate topic exists
	defaultQueue := b.GetConfig().DefaultQueue
	_, err := b.service.TopicAdminClient.GetTopic(ctx, &pubsubpb.GetTopicRequest{
		Topic: fmt.Sprintf("projects/%s/topics/%s", b.service.Project(), defaultQueue),
	})
	if status.Code(err) == codes.NotFound {
		return nil, fmt.Errorf("topic does not exist, instead got %s", defaultQueue)
	}
	if err != nil {
		return nil, err
	}

	// Validate subscription exists
	_, err = b.service.SubscriptionAdminClient.GetSubscription(ctx, &pubsubpb.GetSubscriptionRequest{
		Subscription: fmt.Sprintf("projects/%s/subscriptions/%s", b.service.Project(), b.subscriptionName),
	})
	if status.Code(err) == codes.NotFound {
		return nil, fmt.Errorf("subscription does not exist, instead got %s", b.subscriptionName)
	}
	if err != nil {
		return nil, err
	}

	return b, nil
}

// StartConsuming enters a loop and waits for incoming messages
func (b *Broker) StartConsuming(consumerTag string, concurrency int, taskProcessor iface.TaskProcessor) (bool, error) {
	b.consumingMu.RLock()
	defer b.consumingMu.RUnlock()

	select {
	case <-b.GetStopChan():
		// Stopped before starting
		return b.GetRetry(), nil
	default:
	}

	b.Broker.StartConsuming(consumerTag, concurrency, taskProcessor)

	sub := b.service.Subscriber(b.subscriptionName)

	if b.MaxExtension != 0 {
		sub.ReceiveSettings.MaxExtension = b.MaxExtension
	}

	sub.ReceiveSettings.NumGoroutines = concurrency

	// The library runs a function for each message it receives, and receives more messages than
	// the worker can run, as some of them can be delayed tasks
	var pool chan struct{}
	if concurrency > 0 {
		pool = make(chan struct{}, concurrency)
	}
	log.Info("Waiting for messages. To exit press CTRL+C")

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-b.GetStopChan()
		cancel()
	}()

	for {
		err := sub.Receive(ctx, func(ctx context.Context, msg *pubsub.Message) {
			b.consumeOne(ctx, msg, taskProcessor, pool)
		})
		if err == nil {
			break
		}

		log.Error("Failed to receive messages", "error", err)
		continue
	}

	return b.GetRetry(), nil
}

// StopConsuming quits the loop
func (b *Broker) StopConsuming() {
	b.Broker.StopConsuming()

	// Waiting for consuming to have stopped, which waits for tasks being processed
	b.consumingMu.Lock()
	defer b.consumingMu.Unlock()
}

// Publish places a new message on the default queue or the queue pointed to
// by the routing key
func (b *Broker) Publish(ctx context.Context, signature *tasks.Signature) error {
	// Adjust routing key (this decides which queue the message will be published to)
	b.AdjustRoutingKey(signature)

	msg, err := json.Marshal(signature)
	if err != nil {
		return fmt.Errorf("JSON marshal error: %w", err)
	}

	publisher := b.service.Publisher(signature.RoutingKey)
	defer publisher.Stop()

	// Pub/Sub cannot delay messages, workers wait for the ETA of a task instead
	result := publisher.Publish(ctx, &pubsub.Message{
		Data: msg,
	})

	id, err := result.Get(ctx)
	if err != nil {
		log.Error("Failed to send a message", "error", err)
		return err
	}

	log.Info("Sent a message", "message_id", id)
	return nil
}

// maxHold returns how long a message can wait before its task is started. It is delivered again
// after MaxExtension, even if the task is still running, so this leaves half of it for the task.
func (b *Broker) maxHold() time.Duration {
	switch {
	case b.MaxExtension < 0:
		return minAckDeadline / 2 // the deadline is not extended
	case b.MaxExtension == 0:
		return pubsub.DefaultReceiveSettings.MaxExtension / 2
	default:
		return b.MaxExtension / 2
	}
}

// waitForStart waits for the ETA of a task, and then for a slot in the pool. It returns false if
// the message has to be returned to the subscription instead, for example when stopping.
func (b *Broker) waitForStart(ctx context.Context, signature *tasks.Signature, pool chan struct{}) bool {
	ctx, cancel := context.WithTimeout(ctx, b.maxHold())
	defer cancel()

	if signature.ETA != nil {
		if delay := time.Until(*signature.ETA); delay > 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return false
			}
		}
	}

	if ctx.Err() != nil {
		return false
	}
	if pool == nil {
		return true
	}
	select {
	case pool <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	if ctx.Err() != nil { // both were ready
		<-pool
		return false
	}
	return true
}

// consumeOne processes a single message using TaskProcessor
func (b *Broker) consumeOne(ctx context.Context, delivery *pubsub.Message, taskProcessor iface.TaskProcessor, pool chan struct{}) {
	if len(delivery.Data) == 0 {
		delivery.Nack()
		log.Error("Received an empty message", "message_id", delivery.ID)
		return
	}

	sig := new(tasks.Signature)
	decoder := json.NewDecoder(bytes.NewBuffer(delivery.Data))
	decoder.UseNumber()
	if err := decoder.Decode(sig); err != nil {
		delivery.Nack()
		log.Error("Failed to unmarshal a message", "message_id", delivery.ID, "message", string(delivery.Data), "error", err)
		return
	}

	// If the task is not registered return an error
	// and leave the message in the queue
	if !b.IsTaskRegistered(sig.Name) {
		delivery.Nack()
		log.Error("Task is not registered", "message_id", delivery.ID, "task", sig.Name)
		return
	}

	if !b.waitForStart(ctx, sig, pool) {
		delivery.Nack()
		return
	}
	if pool != nil {
		defer func() { <-pool }()
	}

	err := taskProcessor.Process(sig)
	if err != nil {
		delivery.Nack()
		log.Error("Failed to process a task", "message_id", delivery.ID, "task_uuid", sig.UUID, "error", err)
		return
	}

	// Call Ack() after successfully consuming and processing the message
	delivery.Ack()
}
