package redis

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/brokers/iface"
	"github.com/RichardKnop/machinery/v2/common"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/internal/pool"
	"github.com/RichardKnop/machinery/v2/internal/utils"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/tasks"
)

var _ iface.DelayedTaskScanner = (*BrokerGR)(nil)

// BrokerGR represents a Redis broker
type BrokerGR struct {
	common.Broker
	rclient              redis.UniversalClient
	consumingMu          sync.RWMutex   // held for reading while consuming
	processingWG         sync.WaitGroup // use wait group to make sure task processing completes
	pools                pool.Pools
	leases               workerLeases
	redisDelayedTasksKey string
}

// NewGR creates new Broker instance
func NewGR(cnf *config.Config, addrs []string, db int) iface.Broker {
	b := &BrokerGR{Broker: common.NewBroker(cnf)}

	hosts, username, password := utils.SplitRedisAddrs(addrs)
	ropt := &redis.UniversalOptions{
		Addrs:    hosts,
		DB:       db,
		Password: password,
		Username: username,
	}
	if cnf.Redis != nil {
		ropt.MasterName = cnf.Redis.MasterName
	}
	if cnf.TLSConfig != nil {
		ropt.TLSConfig = cnf.TLSConfig
	}

	if cnf.Redis != nil && cnf.Redis.SentinelPassword != "" {
		ropt.SentinelPassword = cnf.Redis.SentinelPassword
	}

	if cnf.Redis != nil && cnf.Redis.ClusterEnabled {
		b.rclient = redis.NewClusterClient(ropt.Cluster())
	} else {
		b.rclient = redis.NewUniversalClient(ropt)
	}
	if cnf.Redis != nil && cnf.Redis.DelayedTasksKey != "" {
		b.redisDelayedTasksKey = cnf.Redis.DelayedTasksKey
	} else {
		b.redisDelayedTasksKey = defaultRedisDelayedTasksKey
	}
	return b
}

// StartConsuming enters a loop and waits for incoming messages
func (b *BrokerGR) StartConsuming(consumerTag string, concurrency int, taskProcessor iface.TaskProcessor) (bool, error) {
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

	// Ping the server to make sure connection is live
	_, err := b.rclient.Ping(context.Background()).Result()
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

	lease, err := b.leases.start(b.GetConfig(), taskProcessor, getQueueGR(b.GetConfig(), taskProcessor), b.eval, b.strings)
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
				task, err = b.nextTask(getQueueGR(b.GetConfig(), taskProcessor), lease)
			}
			if err != nil && !errors.Is(err, redis.Nil) {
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
				if err != nil && !errors.Is(err, redis.Nil) {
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
func (b *BrokerGR) StopConsuming() {
	b.Broker.StopConsuming()

	// Waiting for consuming and the delayed tasks goroutine to have stopped, no more tasks are
	// started after that
	b.consumingMu.Lock()
	defer b.consumingMu.Unlock()

	// Wait for currently processing tasks to finish as well.
	b.processingWG.Wait()
	b.leases.close()

	if err := b.rclient.Close(); err != nil && !errors.Is(err, redis.ErrClosed) {
		log.Warn("Failed to close the Redis client", "error", err)
	}
}

// Publish places a new message on the default queue
func (b *BrokerGR) Publish(ctx context.Context, signature *tasks.Signature) error {
	// Adjust routing key (this decides which queue the message will be published to)
	b.Broker.AdjustRoutingKey(signature)

	msg, err := json.Marshal(signature)
	if err != nil {
		return fmt.Errorf("JSON marshal error: %w", err)
	}

	// Check the ETA signature field, if it is set and it is in the future,
	// delay the task
	if signature.ETA != nil {
		now := time.Now().UTC()

		if signature.ETA.After(now) {
			score := signature.ETA.UnixNano()
			err = b.rclient.ZAdd(context.Background(), b.redisDelayedTasksKey, redis.Z{Score: float64(score), Member: msg}).Err()
			return err
		}
	}

	err = b.rclient.RPush(context.Background(), signature.RoutingKey, msg).Err()
	return err
}

// GetPendingTasks returns a slice of task signatures waiting in the queue
func (b *BrokerGR) GetPendingTasks(queue string) ([]*tasks.Signature, error) {

	if queue == "" {
		queue = b.GetConfig().DefaultQueue
	}
	results, err := b.rclient.LRange(context.Background(), queue, 0, -1).Result()
	if err != nil {
		return nil, err
	}

	taskSignatures := make([]*tasks.Signature, len(results))
	for i, result := range results {
		signature := new(tasks.Signature)
		decoder := json.NewDecoder(strings.NewReader(result))
		decoder.UseNumber()
		if err := decoder.Decode(signature); err != nil {
			return nil, err
		}
		taskSignatures[i] = signature
	}
	return taskSignatures, nil
}

// GetDelayedTasks returns a slice of task signatures that are scheduled, but not yet in the queue
func (b *BrokerGR) GetDelayedTasks() ([]*tasks.Signature, error) {
	results, err := b.rclient.ZRange(context.Background(), b.redisDelayedTasksKey, 0, -1).Result()
	if err != nil {
		return nil, err
	}

	taskSignatures := make([]*tasks.Signature, len(results))
	for i, result := range results {
		signature := new(tasks.Signature)
		decoder := json.NewDecoder(strings.NewReader(result))
		decoder.UseNumber()
		if err := decoder.Decode(signature); err != nil {
			return nil, err
		}
		taskSignatures[i] = signature
	}
	return taskSignatures, nil
}

// ScanDelayedTasks returns some of the delayed tasks, see iface.DelayedTaskScanner
func (b *BrokerGR) ScanDelayedTasks(cursor uint64, count int) ([]*tasks.Signature, uint64, error) {
	if count < 1 {
		return nil, 0, errInvalidScanCount
	}

	entries, nextCursor, err := b.rclient.ZScan(context.Background(), b.redisDelayedTasksKey, cursor, "", int64(count)).Result()
	if err != nil {
		return nil, 0, err
	}

	signatures, err := decodeScannedTasks(entries)
	if err != nil {
		return nil, 0, err
	}
	return signatures, nextCursor, nil
}

// consume runs a task for each delivered message. Its slot was taken from the pool when it was
// received, and is returned once the task has finished.
//
// Only the first error is returned. It stays in errorsChan until it is read, so tasks failing after
// that never have to wait.
func (b *BrokerGR) consume(deliveries <-chan []byte, pool chan struct{}, taskProcessor iface.TaskProcessor, stopConsumer chan struct{}, errorsChan chan error) error {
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
func (b *BrokerGR) consumeOne(delivery []byte, taskProcessor iface.TaskProcessor) error {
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
func (b *BrokerGR) nextTask(queue string, lease *workerLease) (result []byte, err error) {

	pollPeriodMilliseconds := 1000 // default poll period for normal tasks
	if b.GetConfig().Redis != nil {
		configuredPollPeriod := b.GetConfig().Redis.NormalTasksPollPeriod
		if configuredPollPeriod > 0 {
			pollPeriodMilliseconds = configuredPollPeriod
		}
	}
	pollPeriod := time.Duration(pollPeriodMilliseconds) * time.Millisecond

	if lease != nil {
		return lease.receive(func(queue, processing string) ([]byte, error) {
			return b.rclient.BLMove(context.Background(), queue, processing, "LEFT", "RIGHT", pollPeriod).Bytes()
		})
	}

	items, err := b.rclient.BLPop(context.Background(), pollPeriod, queue).Result()
	if err != nil {
		return []byte{}, err
	}

	// items[0] - the name of the key where an element was popped
	// items[1] - the value of the popped element
	if len(items) != 2 {
		return []byte{}, redis.Nil
	}

	result = []byte(items[1])

	return result, nil
}

// nextDelayedTask returns the first delayed task which is due, or redis.Nil. It is not removed.
func (b *BrokerGR) nextDelayedTask(key string) ([]byte, error) {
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

	//nolint:staticcheck // The command replacing it needs Redis 6.2
	items, err := b.rclient.ZRangeByScore(context.Background(), key, &redis.ZRangeBy{
		Min: "0", Max: strconv.FormatInt(time.Now().UnixNano(), 10), Count: 1,
	}).Result()
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, redis.Nil
	}
	return []byte(items[0]), nil
}

// eval runs a script which returns a number
func (b *BrokerGR) eval(script string, keys []string, args ...any) (int64, error) {
	return redis.NewScript(script).Run(context.Background(), b.rclient, keys, args...).Int64()
}

// strings runs a command which returns a list of strings
func (b *BrokerGR) strings(command string, args ...any) ([]string, error) {
	return b.rclient.Do(context.Background(), append([]any{command}, args...)...).StringSlice()
}

func (b *BrokerGR) requeueMessage(delivery []byte, taskProcessor iface.TaskProcessor) {
	if err := b.pushMessage(delivery, taskProcessor); err != nil {
		log.Error("Failed to requeue a message, it is lost", "message", string(delivery), "error", err)
	}
}

// pushMessage adds a message to the queue of the worker
func (b *BrokerGR) pushMessage(delivery []byte, taskProcessor iface.TaskProcessor) error {
	if lease := b.leases.get(taskProcessor); lease != nil {
		lease.requeue(string(delivery))
		return nil
	}

	return b.rclient.RPush(context.Background(), getQueueGR(b.GetConfig(), taskProcessor), delivery).Err()
}

func getQueueGR(config *config.Config, taskProcessor iface.TaskProcessor) string {
	customQueue := taskProcessor.CustomQueue()
	if customQueue == "" {
		return config.DefaultQueue
	}
	return customQueue
}
