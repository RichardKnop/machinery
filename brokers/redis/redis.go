package redis

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-redsync/redsync/v4"
	redsyncredis "github.com/go-redsync/redsync/v4/redis/redigo"
	"github.com/gomodule/redigo/redis"

	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/brokers/iface"
	"github.com/RichardKnop/machinery/v2/common"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/internal/pool"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/tasks"
)

const (
	defaultRedisDelayedTasksKey = "delayed_tasks"

	// defaultReadTimeout is used if the configuration does not have one
	defaultReadTimeout = 15 * time.Second

	// errorPause is how long to wait after failing to receive tasks, before trying again
	errorPause = time.Second
)

var errInvalidScanCount = errors.New("Count has to be greater than 0")

var _ iface.DelayedTaskScanner = (*Broker)(nil)

// Broker represents a Redis broker
type Broker struct {
	common.Broker
	common.RedisConnector
	host         string
	username     string
	password     string
	db           int
	pool         atomic.Pointer[redis.Pool] // created on first use, which can be while stopping
	consumingMu  sync.RWMutex               // held for reading while consuming
	processingWG sync.WaitGroup             // use wait group to make sure task processing completes
	pools        pool.Pools
	leases       workerLeases
	// If set, path to a socket file overrides hostname
	socketPath           string
	redsync              *redsync.Redsync
	redisOnce            sync.Once
	redisDelayedTasksKey string
}

// New creates new Broker instance
func New(cnf *config.Config, host, username, password, socketPath string, db int) iface.Broker {
	b := &Broker{Broker: common.NewBroker(cnf)}
	b.host = host
	b.db = db
	b.username = username
	b.password = password
	b.socketPath = socketPath

	if cnf.Redis != nil && cnf.Redis.DelayedTasksKey != "" {
		b.redisDelayedTasksKey = cnf.Redis.DelayedTasksKey
	} else {
		b.redisDelayedTasksKey = defaultRedisDelayedTasksKey
	}

	return b
}

// StartConsuming enters a loop and waits for incoming messages
func (b *Broker) StartConsuming(consumerTag string, concurrency int, taskProcessor iface.TaskProcessor) (bool, error) {
	b.consumingMu.RLock()
	defer b.consumingMu.RUnlock()

	select {
	case <-b.GetStopChan():
		// Stopped before starting, or while restarting after an error
		return b.GetRetry(), nil
	default:
	}

	if concurrency < 1 {
		concurrency = runtime.GOMAXPROCS(0) * 2
	}

	b.Broker.StartConsuming(consumerTag, concurrency, taskProcessor)

	conn := b.open()
	defer conn.Close()

	// Ping the server to make sure connection is live
	_, err := conn.Do("PING")
	if err != nil {
		b.GetRetryFunc()(b.GetStopChan())

		// Return err if retry is still true.
		// If retry is false, broker.StopConsuming() has been called and
		// therefore Redis might have been stopped. Return nil exit
		// StartConsuming()
		if b.GetRetry() {
			return b.GetRetry(), err
		}
		return b.GetRetry(), errs.ErrConsumerStopped
	}

	lease, err := b.leases.start(b.GetConfig(), taskProcessor, getQueue(b.GetConfig(), taskProcessor), b.eval, b.strings)
	if err != nil {
		b.GetRetryFunc()(b.GetStopChan())
		if b.GetRetry() {
			return true, fmt.Errorf("Start lease error: %w", err)
		}
		return false, errs.ErrConsumerStopped
	}

	b.ResetRetryFunc()

	// Messages are only received once there is a slot to run them, so they stay available to
	// other workers until then
	pool := b.pools.Get(taskProcessor, concurrency)
	deliveries := make(chan []byte)
	stopConsumer := make(chan struct{})
	errorsChan := make(chan error, 1)

	// pause waits before trying again after an error, unless consuming is stopped
	pause := func() {
		select {
		case <-b.GetStopChan():
		case <-stopConsumer:
		case <-time.After(errorPause):
		}
	}

	// A receiving goroutine keeps popping messages from the queue by BLPOP
	go func() {
		defer close(deliveries)

		log.Info("Waiting for messages. To exit press CTRL+C")

		for {
			select {
			// A way to stop this goroutine from b.StopConsuming
			case <-b.GetStopChan():
				return
			case <-stopConsumer:
				return
			case <-pool:
			}

			// Both can be ready, do not receive messages after stopping
			select {
			case <-b.GetStopChan():
				pool <- struct{}{}
				return
			case <-stopConsumer:
				pool <- struct{}{}
				return
			default:
			}

			var task []byte
			var err error
			if taskProcessor.PreConsumeHandler() {
				task, err = b.nextTask(getQueue(b.GetConfig(), taskProcessor), lease)
			}
			if err != nil && !errors.Is(err, redis.ErrNil) {
				pool <- struct{}{}
				pause()

				// Makes the worker connect again
				select {
				case errorsChan <- fmt.Errorf("Receive message error: %w", err):
				default: // a task failed at the same time
				}
				select {
				case <-b.GetStopChan():
				case <-stopConsumer:
				}
				return
			}
			if len(task) == 0 {
				pool <- struct{}{}
				continue
			}
			deliveries <- task
		}
	}()

	// A goroutine to watch for delayed tasks and move them to their queue once they are due
	delayedDone := make(chan struct{})
	go func() {
		defer close(delayedDone)

		for {
			select {
			// A way to stop this goroutine from b.StopConsuming
			case <-b.GetStopChan():
				return
			case <-stopConsumer:
				return
			default:
				task, err := b.nextDelayedTask(b.redisDelayedTasksKey)
				if err == nil {
					err = moveDelayedTask(b.eval, b.redisDelayedTasksKey, task, b.AdjustRoutingKey)
				}
				if err != nil && !errors.Is(err, redis.ErrNil) {
					log.Warn("Failed to receive delayed tasks", "error", err)
					pause()
				}
			}
		}
	}()

	err = b.consume(deliveries, pool, taskProcessor, stopConsumer, errorsChan)
	// Waiting for the delayed tasks goroutine, so it does not keep running after a restart
	<-delayedDone
	if err != nil {
		if !b.GetRetry() {
			// Stopped at the same time, which is not a failure of the worker
			log.Error("Failed to consume a task", "error", err)
			b.processingWG.Wait()
			return false, nil
		}
		return b.GetRetry(), err
	}

	// Waiting for any tasks being processed to finish
	b.processingWG.Wait()

	return b.GetRetry(), nil
}

// StopConsuming quits the loop
func (b *Broker) StopConsuming() {
	b.Broker.StopConsuming()

	// Waiting for consuming and the delayed tasks goroutine to have stopped, no more tasks are
	// started after that
	b.consumingMu.Lock()
	defer b.consumingMu.Unlock()

	// Wait for currently processing tasks to finish as well.
	b.processingWG.Wait()
	b.leases.close()

	if pool := b.pool.Load(); pool != nil {
		if err := pool.Close(); err != nil {
			log.Warn("Failed to close the Redis pool", "error", err)
		}
	}
}

// Publish places a new message on the default queue
func (b *Broker) Publish(ctx context.Context, signature *tasks.Signature) error {
	// Adjust routing key (this decides which queue the message will be published to)
	b.Broker.AdjustRoutingKey(signature)

	msg, err := json.Marshal(signature)
	if err != nil {
		return fmt.Errorf("JSON marshal error: %w", err)
	}

	conn := b.open()
	defer conn.Close()

	// Check the ETA signature field, if it is set and it is in the future,
	// delay the task
	if signature.ETA != nil {
		now := time.Now().UTC()

		if signature.ETA.After(now) {
			score := signature.ETA.UnixNano()
			_, err = conn.Do("ZADD", b.redisDelayedTasksKey, score, msg)
			return err
		}
	}

	_, err = conn.Do("RPUSH", signature.RoutingKey, msg)
	return err
}

// GetPendingTasks returns a slice of task signatures waiting in the queue
func (b *Broker) GetPendingTasks(queue string) ([]*tasks.Signature, error) {
	conn := b.open()
	defer conn.Close()

	if queue == "" {
		queue = b.GetConfig().DefaultQueue
	}
	dataBytes, err := conn.Do("LRANGE", queue, 0, -1)
	if err != nil {
		return nil, err
	}
	results, err := redis.ByteSlices(dataBytes, err)
	if err != nil {
		return nil, err
	}

	taskSignatures := make([]*tasks.Signature, len(results))
	for i, result := range results {
		signature := new(tasks.Signature)
		decoder := json.NewDecoder(bytes.NewReader(result))
		decoder.UseNumber()
		if err := decoder.Decode(signature); err != nil {
			return nil, err
		}
		taskSignatures[i] = signature
	}
	return taskSignatures, nil
}

// GetDelayedTasks returns a slice of task signatures that are scheduled, but not yet in the queue
func (b *Broker) GetDelayedTasks() ([]*tasks.Signature, error) {
	conn := b.open()
	defer conn.Close()

	dataBytes, err := conn.Do("ZRANGE", b.redisDelayedTasksKey, 0, -1)
	if err != nil {
		return nil, err
	}
	results, err := redis.ByteSlices(dataBytes, err)
	if err != nil {
		return nil, err
	}

	taskSignatures := make([]*tasks.Signature, len(results))
	for i, result := range results {
		signature := new(tasks.Signature)
		decoder := json.NewDecoder(bytes.NewReader(result))
		decoder.UseNumber()
		if err := decoder.Decode(signature); err != nil {
			return nil, err
		}
		taskSignatures[i] = signature
	}
	return taskSignatures, nil
}

// ScanDelayedTasks returns some of the delayed tasks, see iface.DelayedTaskScanner
func (b *Broker) ScanDelayedTasks(cursor uint64, count int) ([]*tasks.Signature, uint64, error) {
	if count < 1 {
		return nil, 0, errInvalidScanCount
	}

	conn := b.open()
	defer conn.Close()

	reply, err := redis.Values(conn.Do("ZSCAN", b.redisDelayedTasksKey, cursor, "COUNT", count))
	if err != nil {
		return nil, 0, err
	}

	var (
		nextCursor uint64
		entries    []string
	)
	if _, err := redis.Scan(reply, &nextCursor, &entries); err != nil {
		return nil, 0, err
	}

	signatures, err := decodeScannedTasks(entries)
	if err != nil {
		return nil, 0, err
	}
	return signatures, nextCursor, nil
}

// decodeScannedTasks decodes the reply of ZSCAN, in which each task is followed by its score
func decodeScannedTasks(entries []string) ([]*tasks.Signature, error) {
	signatures := make([]*tasks.Signature, 0, len(entries)/2)
	for i := 0; i+1 < len(entries); i += 2 {
		signature := new(tasks.Signature)
		decoder := json.NewDecoder(strings.NewReader(entries[i]))
		decoder.UseNumber()
		if err := decoder.Decode(signature); err != nil {
			return nil, err
		}
		signatures = append(signatures, signature)
	}
	return signatures, nil
}

// consume runs a task for each delivered message. Its slot was taken from the pool when it was
// received, and is returned once the task has finished.
//
// Only the first error is returned. It stays in errorsChan until it is read, so tasks failing after
// that never have to wait.
func (b *Broker) consume(deliveries <-chan []byte, pool chan struct{}, taskProcessor iface.TaskProcessor, stopConsumer chan struct{}, errorsChan chan error) error {
	for {
		select {
		case err := <-errorsChan:
			// Stop receiving messages, and return those already received to the queue
			close(stopConsumer)
			for d := range deliveries {
				b.requeueMessage(d, taskProcessor)
				pool <- struct{}{}
			}
			return err
		case d, open := <-deliveries:
			if !open {
				return nil
			}

			b.processingWG.Add(1)

			// Consume the task inside a goroutine so multiple tasks
			// can be processed concurrently
			go func() {
				err := b.consumeOne(d, taskProcessor)
				requeued := errors.Is(err, errRequeued)
				if err != nil && !requeued {
					select {
					case errorsChan <- err:
					default:
						log.Error("Failed to consume a task", "error", err)
					}
				}
				if errs.IsRequeueTask(err) {
					push := func() error { return b.pushMessage(d, taskProcessor) }
					requeueTask(push, d, b.GetStopChan(), errorPause)
				} else if lease := b.leases.get(taskProcessor); lease != nil && !requeued {
					lease.finish(string(d))
				}

				b.processingWG.Done()

				// give slot back to pool
				pool <- struct{}{}
			}()
		}
	}
}

// consumeOne processes a single message using TaskProcessor. It returns errRequeued if the message was
// requeued instead.
func (b *Broker) consumeOne(delivery []byte, taskProcessor iface.TaskProcessor) error {
	signature := new(tasks.Signature)
	decoder := json.NewDecoder(bytes.NewReader(delivery))
	decoder.UseNumber()
	if err := decoder.Decode(signature); err != nil {
		return errs.NewErrCouldNotUnmarshalTaskSignature(delivery, err)
	}

	// If the task is not registered, we requeue it,
	// there might be different workers for processing specific tasks
	if !b.IsTaskRegistered(signature.Name) {
		if signature.IgnoreWhenTaskNotRegistered {
			return nil
		}
		log.Info("Task not registered with this worker, requeuing", "message", string(delivery))
		b.requeueMessage(delivery, taskProcessor)
		return errRequeued
	}

	log.Debug("Received new message", "message", string(delivery))

	err := taskProcessor.Process(signature)
	if errors.Is(err, errs.ErrStopTaskDeletion) {
		return nil // only used by SQS
	}
	return err
}

// nextTask pops next available task from the default queue
func (b *Broker) nextTask(queue string, lease *workerLease) (result []byte, err error) {
	conn := b.open()
	defer conn.Close()

	pollPeriodMilliseconds := 1000 // default poll period for normal tasks
	if b.GetConfig().Redis != nil {
		configuredPollPeriod := b.GetConfig().Redis.NormalTasksPollPeriod
		if configuredPollPeriod > 0 {
			pollPeriodMilliseconds = configuredPollPeriod
		}
	}
	pollPeriod := time.Duration(pollPeriodMilliseconds) * time.Millisecond

	// Issue 548: BLPOP expects an integer timeout expresses in seconds.
	// The call will if the value is a float. Convert to integer using
	// math.Ceil():
	//   math.Ceil(0.0) --> 0 (block indefinitely)
	//   math.Ceil(0.2) --> 1 (timeout after 1 second)
	pollPeriodSeconds := math.Ceil(pollPeriod.Seconds())

	// The reply takes up to the poll period, in addition to the usual timeout
	readTimeout := defaultReadTimeout
	if cnf := b.GetConfig().Redis; cnf != nil && cnf.ReadTimeout > 0 {
		readTimeout = time.Duration(cnf.ReadTimeout) * time.Second
	}
	timeout := time.Duration(pollPeriodSeconds)*time.Second + readTimeout
	if lease != nil {
		return lease.receive(func(queue, processing string) ([]byte, error) {
			return redis.Bytes(redis.DoWithTimeout(conn, timeout, "BLMOVE", queue, processing, "LEFT", "RIGHT", pollPeriodSeconds))
		})
	}

	items, err := redis.ByteSlices(redis.DoWithTimeout(conn, timeout, "BLPOP", queue, pollPeriodSeconds))
	if err != nil {
		return []byte{}, err
	}

	// items[0] - the name of the key where an element was popped
	// items[1] - the value of the popped element
	if len(items) != 2 {
		return []byte{}, redis.ErrNil
	}

	result = items[1]

	return result, nil
}

// nextDelayedTask returns the first delayed task which is due, or redis.ErrNil. It is not removed.
func (b *Broker) nextDelayedTask(key string) ([]byte, error) {
	pollPeriod := 500 // default poll period for delayed tasks
	if b.GetConfig().Redis != nil {
		configuredPollPeriod := b.GetConfig().Redis.DelayedTasksPollPeriod
		// the default period is 0, which bombards redis with requests, despite
		// our intention of doing the opposite
		if configuredPollPeriod > 0 {
			pollPeriod = configuredPollPeriod
		}
	}
	// Space out queries to ZSET so we don't bombard redis
	// server with relentless ZRANGEBYSCOREs
	time.Sleep(time.Duration(pollPeriod) * time.Millisecond)

	conn := b.open()
	defer conn.Close()

	items, err := redis.ByteSlices(conn.Do("ZRANGEBYSCORE", key, 0, time.Now().UnixNano(), "LIMIT", 0, 1))
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, redis.ErrNil
	}
	return items[0], nil
}

// eval runs a script which returns a number
func (b *Broker) eval(script string, keys []string, args ...any) (int64, error) {
	conn := b.open()
	defer conn.Close()

	return redis.Int64(redis.NewScript(len(keys), script).Do(conn, redis.Args{}.AddFlat(keys).Add(args...)...))
}

// strings runs a command which returns a list of strings
func (b *Broker) strings(command string, args ...any) ([]string, error) {
	conn := b.open()
	defer conn.Close()

	return redis.Strings(conn.Do(command, args...))
}

// open returns or creates instance of Redis connection
func (b *Broker) open() redis.Conn {
	b.redisOnce.Do(func() {
		pool := b.NewPool(b.socketPath, b.host, b.username, b.password, b.db, b.GetConfig().Redis, b.GetConfig().TLSConfig)
		b.redsync = redsync.New(redsyncredis.NewPool(pool))
		b.pool.Store(pool)
	})

	return b.pool.Load().Get()
}

func getQueue(config *config.Config, taskProcessor iface.TaskProcessor) string {
	customQueue := taskProcessor.CustomQueue()
	if customQueue == "" {
		return config.DefaultQueue
	}
	return customQueue
}

func (b *Broker) requeueMessage(delivery []byte, taskProcessor iface.TaskProcessor) {
	if err := b.pushMessage(delivery, taskProcessor); err != nil {
		log.Error("Failed to requeue a message, it is lost", "message", string(delivery), "error", err)
	}
}

// pushMessage adds a message to the queue of the worker
func (b *Broker) pushMessage(delivery []byte, taskProcessor iface.TaskProcessor) error {
	if lease := b.leases.get(taskProcessor); lease != nil {
		lease.requeue(string(delivery))
		return nil
	}

	conn := b.open()
	defer conn.Close()

	_, err := conn.Do("RPUSH", getQueue(b.GetConfig(), taskProcessor), delivery)
	return err
}
