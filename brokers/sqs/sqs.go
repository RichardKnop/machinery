package sqs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/brokers/iface"
	sqsiface "github.com/RichardKnop/machinery/v2/brokers/iface/sqs"
	"github.com/RichardKnop/machinery/v2/common"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/internal/pool"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/tasks"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

const (
	maxAWSSQSDelay = time.Minute * 15 // Max supported SQS delay is 15 min: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html
)

// Broker represents a AWS SQS broker
// There are examples on: https://docs.aws.amazon.com/sdk-for-go/v1/developer-guide/sqs-example-create-queue.html
type Broker struct {
	common.Broker
	processingWG sync.WaitGroup // use wait group to make sure task processing completes on interrupt signal
	pools        pool.Pools
	consumingMu  sync.RWMutex // read locked while consuming, there can be several workers
	service      sqsiface.API
}

// New creates new Broker instance
func New(cnf *config.Config) (iface.Broker, error) {
	b := &Broker{Broker: common.NewBroker(cnf)}
	if cnf.SQS != nil && cnf.SQS.Client != nil {
		// Use provided *SQS client
		b.service = cnf.SQS.Client
	} else {
		cfg, err := awsconfig.LoadDefaultConfig(context.TODO())
		if err != nil {
			return nil, fmt.Errorf("%w: unable to load AWS SDK config: ", err)
		}

		b.service = sqs.NewFromConfig(cfg)
	}

	return b, nil
}

// StartConsuming enters a loop and waits for incoming messages. The number of tasks
// processed at the same time is not limited if concurrency is 0.
func (b *Broker) StartConsuming(consumerTag string, concurrency int, taskProcessor iface.TaskProcessor) (bool, error) {
	b.consumingMu.RLock()
	defer b.consumingMu.RUnlock()

	select {
	case <-b.GetStopChan():
		// Stopped while restarting after an error
		return b.GetRetry(), nil
	default:
	}

	b.Broker.StartConsuming(consumerTag, concurrency, taskProcessor)
	qURL := b.getQueueURL(taskProcessor)

	deliveries := make(chan *sqs.ReceiveMessageOutput, concurrency)
	pool := b.pools.Get(taskProcessor, concurrency)

	// Stop receiving as soon as consuming stops, whether because of an error or StopConsuming.
	// Otherwise the goroutine would keep taking messages from the queue with nobody to process them.
	stop := make(chan struct{})
	defer func() {
		close(stop)
		for delivery := range deliveries {
			b.release(delivery, qURL)
			if concurrency > 0 {
				pool <- struct{}{}
			}
		}
	}()

	go func() {
		defer close(deliveries)

		log.Info("Waiting for messages. To exit press CTRL+C", "queue", *qURL)

		b.receive(stop, qURL, deliveries, concurrency, pool)
	}()

	if err := b.consume(deliveries, concurrency, taskProcessor, pool); err != nil {
		if !b.GetRetry() {
			// Stopped at the same time, which is not a failure of the worker
			log.Error("Failed to consume a task", "error", err)
			b.processingWG.Wait()
			return false, nil
		}
		return b.GetRetry(), err
	}

	return b.GetRetry(), nil
}

// receive sends messages from the queue to deliveries until it is told to stop.
//
// A request in progress is not cancelled when stopping. SQS could still assign a message to
// it, which would then be lost until its visibility timeout expires.
func (b *Broker) receive(stop <-chan struct{}, qURL *string, deliveries chan<- *sqs.ReceiveMessageOutput, concurrency int, pool chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}

		if concurrency > 0 {
			select {
			case <-stop:
				return
			case <-pool:
			}
		}

		output, err := b.receiveMessage(qURL)
		if err != nil {
			log.Error("Failed to receive a message", "error", err)
		}
		if err != nil || len(output.Messages) == 0 {
			if concurrency > 0 {
				//return back to pool right away
				pool <- struct{}{}
			}
			continue
		}

		// Always read, StartConsuming releases messages received after consuming has stopped
		deliveries <- output
	}
}

// release makes a message which is not going to be processed available to other consumers
// straight away, instead of after its visibility timeout
func (b *Broker) release(delivery *sqs.ReceiveMessageOutput, qURL *string) {
	_, err := b.service.ChangeMessageVisibility(context.TODO(), &sqs.ChangeMessageVisibilityInput{
		QueueUrl:          qURL,
		ReceiptHandle:     delivery.Messages[0].ReceiptHandle,
		VisibilityTimeout: 0,
	})
	if err != nil {
		log.Error("Failed to release a message", "error", err)
	}
}

// StopConsuming quits the loop
func (b *Broker) StopConsuming() {
	b.Broker.StopConsuming()

	// Waiting for consuming and receiving to have stopped, no more tasks are started after that
	b.consumingMu.Lock()
	defer b.consumingMu.Unlock()

	// Waiting for any tasks being processed to finish
	b.processingWG.Wait()
}

// Publish places a new message on the default queue
func (b *Broker) Publish(ctx context.Context, signature *tasks.Signature) error {
	msg, err := json.Marshal(signature)
	if err != nil {
		return fmt.Errorf("JSON marshal error: %s", err)
	}

	// Check that signature.RoutingKey is set, if not switch to DefaultQueue
	b.AdjustRoutingKey(signature)

	MsgInput := &sqs.SendMessageInput{
		MessageBody: aws.String(string(msg)),
		QueueUrl:    aws.String(b.GetConfig().Broker + "/" + signature.RoutingKey),
	}

	// if this is a fifo queue, there needs to be some additional parameters.
	if strings.HasSuffix(signature.RoutingKey, ".fifo") {
		// Use Machinery's signature Task UUID as SQS Message Group ID.
		MsgDedupID := signature.UUID
		MsgInput.MessageDeduplicationId = aws.String(MsgDedupID)

		// Do not Use Machinery's signature Group UUID as SQS Message Group ID, instead use BrokerMessageGroupId
		MsgGroupID := signature.BrokerMessageGroupId
		if MsgGroupID == "" {
			return fmt.Errorf("please specify BrokerMessageGroupId attribute for task Signature when submitting a task to FIFO queue")
		}
		MsgInput.MessageGroupId = aws.String(MsgGroupID)
	}

	// Check the ETA signature field, if it is set and it is in the future,
	// and is not a fifo queue, set a delay in seconds for the task.
	if signature.ETA != nil && !strings.HasSuffix(signature.RoutingKey, ".fifo") {
		now := time.Now().UTC()
		delay := signature.ETA.Sub(now)
		if delay > 0 {
			if delay > maxAWSSQSDelay {
				return errors.New("Max AWS SQS delay exceeded")
			}
			// Delays are in whole seconds, round up so that the task never runs before its ETA
			MsgInput.DelaySeconds = int32(math.Ceil(delay.Seconds()))
		}
	}

	result, err := b.service.SendMessage(ctx, MsgInput)

	if err != nil {
		log.Error("Failed to send a message", "error", err)
		return err

	}
	log.Info("Sent a message", "message_id", *result.MessageId)
	return nil

}

// consume is a method which keeps consuming deliveries from a channel, until there is an error or a stop signal
func (b *Broker) consume(deliveries <-chan *sqs.ReceiveMessageOutput, concurrency int, taskProcessor iface.TaskProcessor, pool chan struct{}) error {

	errorsChan := make(chan error)

	// Only the first error is returned, tasks failing after that must not wait for it to be read
	done := make(chan struct{})
	defer close(done)

	for {
		whetherContinue, err := b.consumeDeliveries(deliveries, concurrency, taskProcessor, pool, errorsChan, done)
		if err != nil {
			return err
		}
		if !whetherContinue {
			return nil
		}
	}
}

// consumeOne is a method consumes a delivery. If a delivery was consumed successfully, it will be deleted from AWS SQS
func (b *Broker) consumeOne(delivery *sqs.ReceiveMessageOutput, taskProcessor iface.TaskProcessor) error {
	if len(delivery.Messages) == 0 {
		log.Error("Received an empty message")
		return fmt.Errorf("received empty message, the delivery is %v", delivery)
	}

	// Workers sharing the broker can use different queues
	qURL := b.getQueueURL(taskProcessor)

	if b.GetConfig().SQS.VisibilityHeartBeat {
		notify := make(chan struct{})
		defer close(notify)

		b.visibilityHeartbeat(delivery, qURL, notify)
	}

	sig := new(tasks.Signature)
	decoder := json.NewDecoder(strings.NewReader(*delivery.Messages[0].Body))
	decoder.UseNumber()
	if err := decoder.Decode(sig); err != nil {
		log.Error("Failed to unmarshal a message", "message_id", aws.ToString(delivery.Messages[0].MessageId), "message", *delivery.Messages[0].Body, "error", err)
		// if the unmarshal fails, remove the delivery from the queue
		if delErr := b.deleteOne(delivery, qURL); delErr != nil {
			log.Error("Failed to delete a message", "message_id", aws.ToString(delivery.Messages[0].MessageId), "error", delErr)
		}
		return err
	}
	if delivery.Messages[0].ReceiptHandle != nil {
		sig.SQSReceiptHandle = *delivery.Messages[0].ReceiptHandle
	}

	// If the task is not registered return an error
	// and leave the message in the queue
	if !b.IsTaskRegistered(sig.Name) {
		if sig.IgnoreWhenTaskNotRegistered {
			if err := b.deleteOne(delivery, qURL); err != nil {
				log.Error("Failed to delete a message", "message_id", aws.ToString(delivery.Messages[0].MessageId), "error", err)
			}
		}
		return fmt.Errorf("task %s is not registered", sig.Name)
	}

	err := taskProcessor.Process(sig)
	if err != nil {
		// stop task deletion in case we want to send messages to dlq in sqs
		if errors.Is(err, errs.ErrStopTaskDeletion) {
			return nil
		}
		return err
	}
	// Delete message after successfully consuming and processing the message
	if err = b.deleteOne(delivery, qURL); err != nil {
		log.Error("Failed to delete a message", "message_id", aws.ToString(delivery.Messages[0].MessageId), "error", err)
	}
	return err
}

// deleteOne is a method delete a delivery from AWS SQS
func (b *Broker) deleteOne(delivery *sqs.ReceiveMessageOutput, qURL *string) error {
	_, err := b.service.DeleteMessage(context.TODO(), &sqs.DeleteMessageInput{
		QueueUrl:      qURL,
		ReceiptHandle: delivery.Messages[0].ReceiptHandle,
	})

	if err != nil {
		return err
	}
	return nil
}

// receiveMessage is a method receives a message from specified queue url
func (b *Broker) receiveMessage(qURL *string) (*sqs.ReceiveMessageOutput, error) {
	var waitTimeSeconds int
	var visibilityTimeout *int
	if b.GetConfig().SQS != nil {
		waitTimeSeconds = b.GetConfig().SQS.WaitTimeSeconds
		visibilityTimeout = b.GetConfig().SQS.VisibilityTimeout
	}

	input := &sqs.ReceiveMessageInput{
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{
			types.MessageSystemAttributeNameSentTimestamp,
		},
		MessageAttributeNames: []string{
			string(types.QueueAttributeNameAll),
		},
		QueueUrl:            qURL,
		MaxNumberOfMessages: 1,
		WaitTimeSeconds:     int32(waitTimeSeconds),
	}
	if visibilityTimeout != nil {
		input.VisibilityTimeout = int32(*visibilityTimeout)
	}
	result, err := b.service.ReceiveMessage(context.TODO(), input)
	if err != nil {
		return nil, err
	}
	return result, err
}

// initializePool is a method which initializes concurrency pool
func (b *Broker) initializePool(pool chan struct{}, concurrency int) {
	for i := 0; i < concurrency; i++ {
		pool <- struct{}{}
	}
}

// consumeDeliveries is a method consuming deliveries from deliveries channel
func (b *Broker) consumeDeliveries(deliveries <-chan *sqs.ReceiveMessageOutput, concurrency int, taskProcessor iface.TaskProcessor, pool chan struct{}, errorsChan chan error, done <-chan struct{}) (bool, error) {
	select {
	case err := <-errorsChan:
		return false, err
	case d := <-deliveries:

		b.processingWG.Add(1)

		// Consume the task inside a goroutine so multiple tasks
		// can be processed concurrently
		go func() {

			if err := b.consumeOne(d, taskProcessor); err != nil {
				select {
				case errorsChan <- err:
				case <-done:
					log.Error("Failed to consume a task", "error", err)
				}
			}

			b.processingWG.Done()

			if concurrency > 0 {
				// give worker back to pool
				pool <- struct{}{}
			}
		}()
	case <-b.GetStopChan():
		return false, nil
	}
	return true, nil
}

// visibilityHeartbeat is a method that sends a heartbeat signal to AWS SQS to keep a message invisible to other consumers while being processed.
func (b *Broker) visibilityHeartbeat(delivery *sqs.ReceiveMessageOutput, qURL *string, notify <-chan struct{}) {
	if b.GetConfig().SQS.VisibilityTimeout == nil || *b.GetConfig().SQS.VisibilityTimeout == 0 {
		return
	}

	ticker := time.NewTicker(time.Duration(*b.GetConfig().SQS.VisibilityTimeout) * 500 * time.Millisecond)

	go func() {
		for {
			select {
			case <-notify:
				ticker.Stop()

				return
			case <-ticker.C:
				// Extend the delivery visibility timeout
				_, err := b.service.ChangeMessageVisibility(context.TODO(), &sqs.ChangeMessageVisibilityInput{
					QueueUrl:          qURL,
					ReceiptHandle:     delivery.Messages[0].ReceiptHandle,
					VisibilityTimeout: int32(*b.GetConfig().SQS.VisibilityTimeout),
				})
				if err != nil {
					log.Error("Failed to change visibility of a message", "error", err)
				}
			}
		}
	}()
}

// getQueueURL is a method returns that returns queueURL first by checking if custom queue was set and usign it
// otherwise using default queueName from config
func (b *Broker) getQueueURL(taskProcessor iface.TaskProcessor) *string {
	queueName := b.GetConfig().DefaultQueue
	if taskProcessor.CustomQueue() != "" {
		queueName = taskProcessor.CustomQueue()
	}

	return aws.String(b.GetConfig().Broker + "/" + queueName)
}
