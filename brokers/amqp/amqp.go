package amqp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/brokers/iface"
	"github.com/RichardKnop/machinery/v2/common"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/internal/pool"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/tasks"
	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

type AMQPConnection struct {
	queueName    string
	connection   *amqp.Connection
	channel      *amqp.Channel
	queue        amqp.Queue
	confirmation <-chan amqp.Confirmation
	errorchan    <-chan *amqp.Error
	cleanup      chan struct{}
}

// Broker represents an AMQP broker
type Broker struct {
	common.Broker
	common.AMQPConnector
	processingWG sync.WaitGroup // use wait group to make sure task processing completes on interrupt signal
	pools        pool.Pools

	connections      map[connectionKey]*AMQPConnection
	connectionsMutex sync.RWMutex
}

// connectionKey identifies an open connection. A queue can be bound using several binding
// keys, each of them has to be declared.
type connectionKey struct {
	queueName  string
	bindingKey string
}

// requeuePause is how long to wait before returning a task to the queue after an error
const requeuePause = time.Second

// errDeliveriesClosed is returned when the channel to RabbitMQ is closed for an unknown reason
var errDeliveriesClosed = errors.New("Channel receiving messages is closed")

// New creates new Broker instance
func New(cnf *config.Config) iface.Broker {
	return &Broker{Broker: common.NewBroker(cnf), AMQPConnector: common.AMQPConnector{}, connections: make(map[connectionKey]*AMQPConnection)}
}

// StartConsuming enters a loop and waits for incoming messages
func (b *Broker) StartConsuming(consumerTag string, concurrency int, taskProcessor iface.TaskProcessor) (bool, error) {
	select {
	case <-b.GetStopChan():
		// Stopped while restarting after an error
		return b.GetRetry(), nil
	default:
	}

	b.Broker.StartConsuming(consumerTag, concurrency, taskProcessor)

	queueName := taskProcessor.CustomQueue()
	if queueName == "" {
		queueName = b.GetConfig().DefaultQueue
	}

	conn, channel, queue, _, amqpCloseChan, err := b.Connect(
		b.GetConfig().Broker,
		b.GetConfig().MultipleBrokerSeparator,
		b.GetConfig().TLSConfig,
		b.GetConfig().AMQP.Exchange,     // exchange name
		b.GetConfig().AMQP.ExchangeType, // exchange type
		queueName,                       // queue name
		true,                            // queue durable
		false,                           // queue delete when unused
		b.GetConfig().AMQP.BindingKey,   // queue binding key
		nil,                             // exchange declare args
		amqp.Table(b.GetConfig().AMQP.QueueDeclareArgs), // queue declare args
		amqp.Table(b.GetConfig().AMQP.QueueBindingArgs), // queue binding args
	)
	if err != nil {
		b.GetRetryFunc()(b.GetStopChan())
		return b.GetRetry(), err
	}
	b.ResetRetryFunc()

	// Tasks can still be running after an error, and need the channel to ack their messages.
	// Otherwise RabbitMQ would deliver them again.
	var running sync.WaitGroup
	closeWhenFinished := func() {
		running.Wait()
		b.Close(channel, conn)
	}
	stopped := false
	defer func() {
		if stopped {
			closeWhenFinished()
		} else {
			go closeWhenFinished() // start again without waiting
		}
	}()

	if consumerTag == "" {
		consumerTag = "machinery_" + uuid.NewString() // needed to cancel it
	}

	if err = channel.Qos(
		b.GetConfig().AMQP.PrefetchCount,
		0,     // prefetch size
		false, // global
	); err != nil {
		return b.GetRetry(), fmt.Errorf("Channel qos error: %w", err)
	}

	deliveries, err := channel.Consume(
		queue.Name,  // queue
		consumerTag, // consumer tag
		false,       // auto-ack
		false,       // exclusive
		false,       // no-local
		false,       // no-wait
		nil,         // arguments
	)
	if err != nil {
		return b.GetRetry(), fmt.Errorf("Queue consume error: %w", err)
	}

	log.Info("Waiting for messages. To exit press CTRL+C")

	if err := b.consume(deliveries, concurrency, taskProcessor, amqpCloseChan, &running); err != nil {
		// Return messages which were received, but not started. This fails if the connection is
		// lost, RabbitMQ requeues them in this case.
		if cancelErr := channel.Cancel(consumerTag, false); cancelErr == nil {
			for d := range deliveries {
				b.nack(d, false, true)
			}
		}
		if !b.GetRetry() {
			// Stopped at the same time, which is not a failure of the worker
			log.Error("Failed to consume a task", "error", err)
			stopped = true
			b.processingWG.Wait()
			return false, nil
		}
		return b.GetRetry(), err
	}

	stopped = true

	// Waiting for any tasks being processed to finish
	b.processingWG.Wait()

	return b.GetRetry(), nil
}

// StopConsuming quits the loop
func (b *Broker) StopConsuming() {
	b.Broker.StopConsuming()

	// Waiting for any tasks being processed to finish
	b.processingWG.Wait()
}

// GetOrOpenConnection will return a connection on a particular queue name. Open connections
// are saved to avoid having to reopen connection for multiple queues
func (b *Broker) GetOrOpenConnection(queueName string, queueBindingKey string, exchangeDeclareArgs, queueDeclareArgs, queueBindingArgs amqp.Table) (*AMQPConnection, error) {
	var err error

	b.connectionsMutex.Lock()
	defer b.connectionsMutex.Unlock()

	key := connectionKey{queueName: queueName, bindingKey: queueBindingKey}
	conn, ok := b.connections[key]
	if !ok {
		conn = &AMQPConnection{
			queueName: queueName,
			cleanup:   make(chan struct{}),
		}
		conn.connection, conn.channel, conn.queue, conn.confirmation, conn.errorchan, err = b.Connect(
			b.GetConfig().Broker,
			b.GetConfig().MultipleBrokerSeparator,
			b.GetConfig().TLSConfig,
			b.GetConfig().AMQP.Exchange,     // exchange name
			b.GetConfig().AMQP.ExchangeType, // exchange type
			queueName,                       // queue name
			true,                            // queue durable
			false,                           // queue delete when unused
			queueBindingKey,                 // queue binding key
			exchangeDeclareArgs,             // exchange declare args
			queueDeclareArgs,                // queue declare args
			queueBindingArgs,                // queue binding args
		)
		if err != nil {
			return nil, fmt.Errorf("Failed to connect to queue %s: %w", queueName, err)
		}

		// Reconnect to the channel if it disconnects/errors out
		go func() {
			select {
			case connErr := <-conn.errorchan:
				select {
				case <-conn.cleanup: // closed by CloseConnections
					return
				default:
				}

				attrs := []any{"queue", queueName}
				if connErr != nil { // it is nil if the connection was closed without an error
					attrs = append(attrs, "error", connErr)
				}
				log.Info("Connection of a queue closed, reconnecting", attrs...)
				b.connectionsMutex.Lock()
				delete(b.connections, key)
				b.connectionsMutex.Unlock()
				_, err := b.GetOrOpenConnection(queueName, queueBindingKey, exchangeDeclareArgs, queueDeclareArgs, queueBindingArgs)
				if err != nil {
					log.Error("Failed to reopen a queue", "queue", queueName, "error", err)
				}
			case <-conn.cleanup:
				return
			}
		}()
		b.connections[key] = conn
	}
	return conn, nil
}

// CloseConnections closes the connections used for publishing. They are opened again when needed.
func (b *Broker) CloseConnections() error {
	b.connectionsMutex.Lock()
	defer b.connectionsMutex.Unlock()

	var closeErrs []error
	for key, conn := range b.connections {
		// Before closing it, as it would be opened again otherwise
		close(conn.cleanup)
		delete(b.connections, key)

		if err := b.Close(conn.channel, conn.connection); err != nil {
			closeErrs = append(closeErrs, fmt.Errorf("queue %s: %w", conn.queueName, err))
		}
	}
	return errors.Join(closeErrs...)
}

// Publish places a new message on the default queue
func (b *Broker) Publish(ctx context.Context, signature *tasks.Signature) error {
	// Adjust routing key (this decides which queue the message will be published to)
	b.AdjustRoutingKey(signature)

	msg, err := json.Marshal(signature)
	if err != nil {
		return fmt.Errorf("JSON marshal error: %w", err)
	}

	queue, bindingKey := b.destinationQueue(signature)

	// Check the ETA signature field, if it is set and it is in the future,
	// delay the task
	if signature.ETA != nil {
		now := time.Now().UTC()

		// Less than a millisecond is too short for RabbitMQ, so send the task straight away
		if delayMs := signature.ETA.Sub(now).Milliseconds(); delayMs > 0 {
			// Make sure the default queue exists once the delay expires, even if no worker
			// has been started by then. Otherwise the task would be dropped.
			if queue == b.GetConfig().DefaultQueue {
				if _, err := b.openQueue(queue, bindingKey); err != nil {
					return err
				}
			}

			return b.delay(signature, delayMs)
		}
	}

	connection, err := b.openQueue(queue, bindingKey)
	if err != nil {
		return err
	}

	channel := connection.channel
	confirmsChan := connection.confirmation

	if err := channel.Publish(
		b.GetConfig().AMQP.Exchange, // exchange name
		signature.RoutingKey,        // routing key
		false,                       // mandatory
		false,                       // immediate
		amqp.Publishing{
			Headers:      amqp.Table(signature.Headers),
			ContentType:  "application/json",
			Body:         msg,
			Priority:     signature.Priority,
			DeliveryMode: amqp.Persistent,
		},
	); err != nil {
		return fmt.Errorf("Failed to publish task: %w", err)
	}

	confirmed := <-confirmsChan

	if confirmed.Ack {
		return nil
	}

	return fmt.Errorf("Failed delivery of delivery tag: %v", confirmed.DeliveryTag)
}

// destinationQueue returns the queue a task will be routed to, and its binding key
func (b *Broker) destinationQueue(signature *tasks.Signature) (queue, bindingKey string) {
	// With a direct exchange, tasks using a custom routing key are sent to a queue of the same name
	if b.isDirectExchange() && signature.RoutingKey != b.GetConfig().AMQP.BindingKey {
		return signature.RoutingKey, signature.RoutingKey
	}

	return b.GetConfig().DefaultQueue, b.GetConfig().AMQP.BindingKey
}

// openQueue declares and binds a queue, unless it has already been done
func (b *Broker) openQueue(queue, bindingKey string) (*AMQPConnection, error) {
	connection, err := b.GetOrOpenConnection(
		queue,
		bindingKey, // queue binding key
		nil,        // exchange declare args
		amqp.Table(b.GetConfig().AMQP.QueueDeclareArgs), // queue declare args
		amqp.Table(b.GetConfig().AMQP.QueueBindingArgs), // queue binding args
	)
	if err != nil {
		return nil, fmt.Errorf("Failed to get a connection for queue %s: %w", queue, err)
	}

	return connection, nil
}

// consume takes delivered messages from the channel and manages a worker pool
// to process tasks concurrently
func (b *Broker) consume(deliveries <-chan amqp.Delivery, concurrency int, taskProcessor iface.TaskProcessor, amqpCloseChan <-chan *amqp.Error, running *sync.WaitGroup) error {
	pool := b.pools.Get(taskProcessor, concurrency)

	// Only the first error is returned. It stays in the channel until it is read, so tasks
	// failing after that never have to wait. They would keep their place in the pool, which
	// the loop below may be waiting for.
	errorsChan := make(chan error, 1)

	for {
		select {
		case amqpErr := <-amqpCloseChan:
			return amqpErr
		case err := <-errorsChan:
			return err
		case d, open := <-deliveries:
			if !open {
				select {
				case amqpErr := <-amqpCloseChan:
					if amqpErr != nil {
						return amqpErr
					}
				default:
				}
				return errDeliveriesClosed
			}

			if concurrency > 0 {
				// get worker from pool (blocks until one is available)
				<-pool
			}

			b.processingWG.Add(1)
			running.Add(1)

			// Consume the task inside a gotourine so multiple tasks
			// can be processed concurrently
			go func() {
				if err := b.consumeOne(d, taskProcessor, true); err != nil {
					select {
					case errorsChan <- err:
					default:
						log.Error("Failed to consume a task", "error", err)
					}
				}

				b.processingWG.Done()
				running.Done()

				if concurrency > 0 {
					// give worker back to pool
					pool <- struct{}{}
				}
			}()
		case <-b.GetStopChan():
			return nil
		}
	}
}

// consumeOne processes a single message using TaskProcessor
func (b *Broker) consumeOne(delivery amqp.Delivery, taskProcessor iface.TaskProcessor, ack bool) error {
	if len(delivery.Body) == 0 {
		b.nack(delivery, true, false)                  // multiple, requeue
		return errors.New("Received an empty message") // RabbitMQ down?
	}

	var multiple, requeue = false, false

	// Unmarshal message body into signature struct
	signature := new(tasks.Signature)
	decoder := json.NewDecoder(bytes.NewReader(delivery.Body))
	decoder.UseNumber()
	if err := decoder.Decode(signature); err != nil {
		b.nack(delivery, multiple, requeue)
		return errs.NewErrCouldNotUnmarshalTaskSignature(delivery.Body, err)
	}

	// If the task is not registered, we nack it and requeue,
	// there might be different workers for processing specific tasks
	if !b.IsTaskRegistered(signature.Name) {
		if !signature.IgnoreWhenTaskNotRegistered {
			requeue = true
		}
		log.Info("Task not registered with this worker", "requeue", requeue, "message", string(delivery.Body))
		b.nack(delivery, multiple, requeue)
		return nil
	}

	log.Debug("Received new message", "message", string(delivery.Body))

	err := taskProcessor.Process(signature)
	if errs.IsRequeueTask(err) {
		// Wait first, as RabbitMQ delivers the message again straight away
		select {
		case <-b.GetStopChan():
		case <-time.After(requeuePause):
		}
		log.Warn("Requeuing a task", "task_uuid", signature.UUID, "error", err)
		b.nack(delivery, false, true)
		return err
	}
	if ack {
		if ackErr := delivery.Ack(multiple); ackErr != nil {
			log.Error("Failed to ack a task, it may be delivered again", "task_uuid", signature.UUID, "error", ackErr)
		}
	}
	if errors.Is(err, errs.ErrStopTaskDeletion) {
		return nil // only used by SQS
	}
	return err
}

// nack rejects a message. If that fails the channel is closed, and RabbitMQ requeues the message
func (b *Broker) nack(delivery amqp.Delivery, multiple, requeue bool) {
	if err := delivery.Nack(multiple, requeue); err != nil {
		log.Error("Failed to nack a message", "error", err)
	}
}

// minDelayQueueExpiresMs is the shortest time a queue for delayed tasks is kept. RabbitMQ drops
// a task if its queue expires between declaring it and publishing the task.
const minDelayQueueExpiresMs = 10_000

// delay a task by delayDuration miliseconds, the way it works is a new queue
// is created without any consumers, the message is then published to this queue
// with appropriate ttl expiration headers, after the expiration, it is sent to
// the proper queue with consumers
func (b *Broker) delay(signature *tasks.Signature, delayMs int64) error {
	if delayMs <= 0 {
		return errors.New("Cannot delay task by 0ms")
	}

	message, err := json.Marshal(signature)
	if err != nil {
		return fmt.Errorf("JSON marshal error: %w", err)
	}

	queueName := b.GetConfig().AMQP.DelayedQueue
	declareQueueArgs := amqp.Table{
		// Exchange where to send messages after TTL expiration.
		"x-dead-letter-exchange": b.GetConfig().AMQP.Exchange,
		// Routing key which use when resending expired messages.
		"x-dead-letter-routing-key": signature.RoutingKey,
	}
	messageProperties := amqp.Publishing{
		Headers:      amqp.Table(signature.Headers),
		ContentType:  "application/json",
		Body:         message,
		DeliveryMode: amqp.Persistent,
		Priority:     signature.Priority, // kept when the message is moved to the proper queue
		Expiration:   fmt.Sprint(delayMs),
	}

	if queueName == "" {
		// It's necessary to redeclare the queue each time (to zero its TTL timer).
		queueName = fmt.Sprintf(
			"delay.%d.%s.%s",
			delayMs, // delay duration in mileseconds
			b.GetConfig().AMQP.Exchange,
			signature.RoutingKey, // routing key
		)
		expiresMs := delayMs * 2
		if expiresMs < minDelayQueueExpiresMs {
			expiresMs = minDelayQueueExpiresMs
			// Older versions use a shorter expiration, and RabbitMQ does not allow declaring
			// the same queue with different arguments
			queueName += ".short"
		}
		declareQueueArgs = amqp.Table{
			// Exchange where to send messages after TTL expiration.
			"x-dead-letter-exchange": b.GetConfig().AMQP.Exchange,
			// Routing key which use when resending expired messages.
			"x-dead-letter-routing-key": signature.RoutingKey,
			// Time in milliseconds
			// after that message will expire and be sent to destination.
			"x-message-ttl": delayMs,
			// Time after that the queue will be deleted.
			"x-expires": expiresMs,
		}
		messageProperties = amqp.Publishing{
			Headers:      amqp.Table(signature.Headers),
			ContentType:  "application/json",
			Body:         message,
			DeliveryMode: amqp.Persistent,
			Priority:     signature.Priority,
		}
	}

	conn, channel, _, _, _, err := b.Connect(
		b.GetConfig().Broker,
		b.GetConfig().MultipleBrokerSeparator,
		b.GetConfig().TLSConfig,
		b.GetConfig().AMQP.Exchange,     // exchange name
		b.GetConfig().AMQP.ExchangeType, // exchange type
		queueName,                       // queue name
		true,                            // queue durable
		b.GetConfig().AMQP.AutoDelete,   // queue delete when unused
		queueName,                       // queue binding key
		nil,                             // exchange declare args
		declareQueueArgs,                // queue declare args
		amqp.Table(b.GetConfig().AMQP.QueueBindingArgs), // queue binding args
	)
	if err != nil {
		return err
	}

	defer b.Close(channel, conn)

	if err := channel.Publish(
		b.GetConfig().AMQP.Exchange, // exchange
		queueName,                   // routing key
		false,                       // mandatory
		false,                       // immediate
		messageProperties,
	); err != nil {
		return err
	}

	return nil
}

func (b *Broker) isDirectExchange() bool {
	return b.GetConfig().AMQP != nil && b.GetConfig().AMQP.ExchangeType == "direct"
}

// AdjustRoutingKey makes sure the routing key is correct.
// If the routing key is an empty string:
// a) set it to binding key for direct exchange type
// b) set it to default queue name
func (b *Broker) AdjustRoutingKey(s *tasks.Signature) {
	if s.RoutingKey != "" {
		return
	}

	if b.isDirectExchange() {
		// The routing algorithm behind a direct exchange is simple - a message goes
		// to the queues whose binding key exactly matches the routing key of the message.
		s.RoutingKey = b.GetConfig().AMQP.BindingKey
		return
	}

	s.RoutingKey = b.GetConfig().DefaultQueue
}

// Helper type for GetPendingTasks to accumulate signatures
type sigDumper struct {
	customQueue string
	Signatures  []*tasks.Signature
}

func (s *sigDumper) Process(sig *tasks.Signature) error {
	s.Signatures = append(s.Signatures, sig)
	return nil
}

func (s *sigDumper) CustomQueue() string {
	return s.customQueue
}

func (*sigDumper) PreConsumeHandler() bool {
	return true
}

func (b *Broker) GetPendingTasks(queue string) ([]*tasks.Signature, error) {
	if queue == "" {
		queue = b.GetConfig().DefaultQueue
	}

	bindingKey := b.GetConfig().AMQP.BindingKey // queue binding key
	conn, err := b.GetOrOpenConnection(
		queue,
		bindingKey, // queue binding key
		nil,        // exchange declare args
		amqp.Table(b.GetConfig().AMQP.QueueDeclareArgs), // queue declare args
		amqp.Table(b.GetConfig().AMQP.QueueBindingArgs), // queue binding args
	)
	if err != nil {
		return nil, fmt.Errorf("Failed to get a connection for queue %s: %w", queue, err)
	}

	channel := conn.channel
	queueInfo, err := channel.QueueDeclarePassive(
		queue,
		true,  // durable
		false, // delete when unused
		false, // exclusive
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		return nil, fmt.Errorf("Failed to get info for queue %s: %w", queue, err)
	}

	// Return all messages received below to the queue
	defer func() {
		if err := channel.Nack(0, true, true); err != nil { // all messages, multiple, requeue
			log.Error("Failed to requeue pending tasks", "queue", queue, "error", err)
		}
	}()

	dumper := &sigDumper{customQueue: queue}
	for i := 0; i < queueInfo.Messages; i++ {
		d, _, err := channel.Get(queue, false)
		if err != nil {
			return nil, fmt.Errorf("Failed to get from queue: %w", err)
		}
		if err := b.consumeOne(d, dumper, false); err != nil {
			log.Warn("Failed to read a pending task", "queue", queue, "error", err)
		}
	}

	return dumper.Signatures, nil
}
