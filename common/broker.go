package common

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/RichardKnop/machinery/v2/brokers/iface"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/retry"
	"github.com/RichardKnop/machinery/v2/tasks"
)

type registeredTaskNames struct {
	sync.RWMutex
	items []string
}

// Broker represents a base broker structure
type Broker struct {
	cnf                 *config.Config
	registeredTaskNames registeredTaskNames
	stopped             atomic.Bool
	retryFunc           func(chan int)
	retryMutex          sync.RWMutex
	retryStopChan       chan int
	stopChan            chan int
	stopOnce            sync.Once
}

// NewBroker creates new Broker instance
func NewBroker(cnf *config.Config) Broker {
	return Broker{
		cnf:           cnf,
		stopChan:      make(chan int),
		retryStopChan: make(chan int),
	}
}

// GetConfig returns config
func (b *Broker) GetConfig() *config.Config {
	return b.cnf
}

// GetRetry returns whether workers should keep trying to consume tasks. It is false after stopping.
func (b *Broker) GetRetry() bool {
	return !b.stopped.Load()
}

// GetRetryFunc returns a function which waits before connecting again, longer each time
func (b *Broker) GetRetryFunc() func(chan int) {
	b.retryMutex.RLock()
	defer b.retryMutex.RUnlock()

	return b.retryFunc
}

// ResetRetryFunc makes the retry function start with short waits again. Call it after connecting.
func (b *Broker) ResetRetryFunc() {
	b.retryMutex.Lock()
	defer b.retryMutex.Unlock()

	b.retryFunc = retry.Closure()
}

// GetRetryStopChan returns a channel which interrupts the retry function when stopping, if it is waiting
func (b *Broker) GetRetryStopChan() chan int {
	return b.retryStopChan
}

// GetStopChan returns a channel which is closed when stopping
func (b *Broker) GetStopChan() chan int {
	return b.stopChan
}

// Publish places a new message on the default queue
func (b *Broker) Publish(signature *tasks.Signature) error {
	return errors.New("Not implemented")
}

// SetRegisteredTaskNames sets registered task names
func (b *Broker) SetRegisteredTaskNames(names []string) {
	b.registeredTaskNames.Lock()
	defer b.registeredTaskNames.Unlock()
	b.registeredTaskNames.items = names
}

// IsTaskRegistered returns true if the task is registered with this broker
func (b *Broker) IsTaskRegistered(name string) bool {
	b.registeredTaskNames.RLock()
	defer b.registeredTaskNames.RUnlock()
	for _, registeredTaskName := range b.registeredTaskNames.items {
		if registeredTaskName == name {
			return true
		}
	}
	return false
}

// GetPendingTasks returns a slice of task.Signatures waiting in the queue
func (b *Broker) GetPendingTasks(queue string) ([]*tasks.Signature, error) {
	return nil, errors.New("Not implemented")
}

// GetDelayedTasks returns a slice of task.Signatures that are scheduled, but not yet in the queue
func (b *Broker) GetDelayedTasks() ([]*tasks.Signature, error) {
	return nil, errors.New("Not implemented")
}

// StartConsuming is a common part of StartConsuming method
func (b *Broker) StartConsuming(consumerTag string, concurrency int, taskProcessor iface.TaskProcessor) {
	// Several workers can use the same broker
	b.retryMutex.Lock()
	defer b.retryMutex.Unlock()

	if b.retryFunc == nil {
		b.retryFunc = retry.Closure()
	}
}

// StopConsuming is a common part of StopConsuming. It can be called more than once, as several
// workers can use the same broker.
func (b *Broker) StopConsuming() {
	// Do not retry from now on
	b.stopped.Store(true)
	// Stop the retry closure earlier
	select {
	case b.retryStopChan <- 1:
		log.Warn("Stopping retries")
	default:
	}
	// Notifying the stop channel stops consuming of messages
	b.stopOnce.Do(func() {
		close(b.stopChan)
		log.Warn("Stopping consuming of messages")
	})
}

// GetRegisteredTaskNames returns registered tasks names
func (b *Broker) GetRegisteredTaskNames() []string {
	b.registeredTaskNames.RLock()
	defer b.registeredTaskNames.RUnlock()
	items := b.registeredTaskNames.items
	return items
}

// AdjustRoutingKey makes sure the routing key is correct.
// If the routing key is an empty string:
// a) set it to binding key for direct exchange type
// b) set it to default queue name
func (b *Broker) AdjustRoutingKey(s *tasks.Signature) {
	if s.RoutingKey != "" {
		return
	}

	s.RoutingKey = b.GetConfig().DefaultQueue
}
