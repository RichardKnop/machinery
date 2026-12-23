package iface

import (
	"context"

	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"
)

// Broker - a common interface for all brokers
type Broker interface {
	GetConfig() *config.Config
	SetRegisteredTaskNames(names []string)
	IsTaskRegistered(name string) bool
	StartConsuming(consumerTag string, concurrency int, p TaskProcessor) (bool, error)
	StopConsuming()
	Publish(ctx context.Context, task *tasks.Signature) error
	GetPendingTasks(queue string) ([]*tasks.Signature, error)
	GetDelayedTasks() ([]*tasks.Signature, error)
	AdjustRoutingKey(s *tasks.Signature)
}

// DelayedTaskScanner is implemented by the Redis brokers. It can be used instead of
// GetDelayedTasks to avoid loading all delayed tasks at once. Use a type assertion to get it
// from a Broker.
type DelayedTaskScanner interface {
	// ScanDelayedTasks returns some of the delayed tasks, and the cursor for getting more.
	// Start with a cursor of 0, and stop when 0 is returned.
	//
	// It uses the ZSCAN command of Redis. The number of tasks returned can be higher or lower
	// than count, and even 0 before the end. Tasks can be returned more than once, and those
	// added or removed while scanning may be missing.
	ScanDelayedTasks(cursor uint64, count int) (delayedTasks []*tasks.Signature, nextCursor uint64, err error)
}

// TaskProcessor - can process a delivered task
// This will probably always be a worker instance
type TaskProcessor interface {
	Process(signature *tasks.Signature) error
	CustomQueue() string
	PreConsumeHandler() bool
}
