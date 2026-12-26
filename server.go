package machinery

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
	"go.opentelemetry.io/otel/attribute"

	"github.com/RichardKnop/machinery/v2/backends/null"
	"github.com/RichardKnop/machinery/v2/backends/result"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/internal/tracing"
	"github.com/RichardKnop/machinery/v2/internal/utils"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/tasks"

	backendsiface "github.com/RichardKnop/machinery/v2/backends/iface"
	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	lockiface "github.com/RichardKnop/machinery/v2/locks/iface"
)

// ErrChordsNotSupported is returned when sending a chord with the null backend. It does not
// store which tasks of a group have finished, so the callback cannot be sent after the last one.
var ErrChordsNotSupported = errors.New("Chords are not supported by the null backend")

// Server is the main Machinery object and stores all configuration
// All the tasks workers process are registered against the server
type Server struct {
	config            *config.Config
	registeredTasks   *sync.Map
	broker            brokersiface.Broker
	backend           backendsiface.Backend
	lock              lockiface.Lock
	scheduler         *cron.Cron
	prePublishHandler func(*tasks.Signature)
}

// NewServer creates Server instance
func NewServer(cnf *config.Config, brokerServer brokersiface.Broker, backendServer backendsiface.Backend, lock lockiface.Lock) *Server {
	srv := &Server{
		config:          cnf,
		registeredTasks: new(sync.Map),
		broker:          brokerServer,
		backend:         backendServer,
		lock:            lock,
		scheduler:       cron.New(),
	}

	// Run scheduler job
	go srv.scheduler.Run()

	return srv
}

// NewWorker creates Worker instance
func (server *Server) NewWorker(consumerTag string, concurrency int) *Worker {
	return &Worker{
		server:      server,
		ConsumerTag: consumerTag,
		Concurrency: concurrency,
		Queue:       "",
	}
}

// NewCustomQueueWorker creates Worker instance with Custom Queue
func (server *Server) NewCustomQueueWorker(consumerTag string, concurrency int, queue string) *Worker {
	return &Worker{
		server:      server,
		ConsumerTag: consumerTag,
		Concurrency: concurrency,
		Queue:       queue,
	}
}

// GetBroker returns broker
func (server *Server) GetBroker() brokersiface.Broker {
	return server.broker
}

// SetBroker sets broker
func (server *Server) SetBroker(broker brokersiface.Broker) {
	server.broker = broker
}

// GetBackend returns backend
func (server *Server) GetBackend() backendsiface.Backend {
	return server.backend
}

// SetBackend sets backend
func (server *Server) SetBackend(backend backendsiface.Backend) {
	server.backend = backend
}

// GetConfig returns connection object
func (server *Server) GetConfig() *config.Config {
	return server.config
}

// SetConfig sets config
func (server *Server) SetConfig(cnf *config.Config) {
	server.config = cnf
}

// SetPreTaskHandler sets a handler which is called before publishing each task
func (server *Server) SetPreTaskHandler(handler func(*tasks.Signature)) {
	server.prePublishHandler = handler
}

// RegisterTasks registers all tasks at once
func (server *Server) RegisterTasks(namedTaskFuncs map[string]any) error {
	for _, task := range namedTaskFuncs {
		if err := tasks.ValidateTask(task); err != nil {
			return err
		}
	}
	for k, v := range namedTaskFuncs {
		server.registeredTasks.Store(k, v)
	}
	server.broker.SetRegisteredTaskNames(server.GetRegisteredTaskNames())
	return nil
}

// RegisterTask registers a single task
func (server *Server) RegisterTask(name string, taskFunc any) error {
	if err := tasks.ValidateTask(taskFunc); err != nil {
		return err
	}
	server.registeredTasks.Store(name, taskFunc)
	server.broker.SetRegisteredTaskNames(server.GetRegisteredTaskNames())
	return nil
}

// IsTaskRegistered returns true if the task name is registered with this broker
func (server *Server) IsTaskRegistered(name string) bool {
	_, ok := server.registeredTasks.Load(name)
	return ok
}

// GetRegisteredTask returns registered task by name
func (server *Server) GetRegisteredTask(name string) (any, error) {
	taskFunc, ok := server.registeredTasks.Load(name)
	if !ok {
		return nil, fmt.Errorf("Task not registered error: %s", name)
	}
	return taskFunc, nil
}

// SendTaskWithContext will inject the trace context in the signature headers before publishing it
func (server *Server) SendTaskWithContext(ctx context.Context, signature *tasks.Signature) (_ *result.AsyncResult, err error) {
	ctx, span := tracing.StartProducer(ctx, "SendTask")
	defer func() { tracing.End(span, err) }()

	tracing.Inject(ctx, signature)

	// Make sure result backend is defined
	if server.backend == nil {
		return nil, errors.New("Result backend required")
	}

	// Auto generate a UUID if not set already
	if signature.UUID == "" {
		taskID := uuid.New().String()
		signature.UUID = fmt.Sprintf("task_%v", taskID)
	}
	tracing.SetSignature(span, signature)

	// Set initial task state to PENDING
	if err := server.backend.SetStatePending(signature); err != nil {
		return nil, fmt.Errorf("Set state pending error: %w", err)
	}

	if server.prePublishHandler != nil {
		server.prePublishHandler(signature)
	}

	if err := server.broker.Publish(ctx, signature); err != nil {
		return nil, fmt.Errorf("Publish message error: %w", err)
	}

	return result.NewAsyncResult(signature, server.backend), nil
}

// SendTask publishes a task to the default queue
func (server *Server) SendTask(signature *tasks.Signature) (*result.AsyncResult, error) {
	return server.SendTaskWithContext(context.Background(), signature)
}

// SendChainWithContext will inject the trace context in all the signature headers before publishing it
func (server *Server) SendChainWithContext(ctx context.Context, chain *tasks.Chain) (_ *result.ChainAsyncResult, err error) {
	ctx, span := tracing.StartProducer(ctx, "SendChain", tracing.WorkflowChain, attribute.Int("chain.tasks.length", len(chain.Tasks)))
	defer func() { tracing.End(span, err) }()

	tracing.Inject(ctx, chain.Tasks...)

	if _, err := server.SendTaskWithContext(ctx, chain.Tasks[0]); err != nil {
		return nil, err
	}

	return result.NewChainAsyncResult(chain.Tasks, server.backend), nil
}

// SendChain triggers a chain of tasks
func (server *Server) SendChain(chain *tasks.Chain) (*result.ChainAsyncResult, error) {
	return server.SendChainWithContext(context.Background(), chain)
}

// SendGroupWithContext will inject the trace context in all the signature headers before publishing it.
// If publishing some of the tasks fails, it returns the first error, and the results of the others.
// Results of tasks which were not published are nil.
func (server *Server) SendGroupWithContext(ctx context.Context, group *tasks.Group, sendConcurrency int) (_ []*result.AsyncResult, err error) {
	ctx, span := tracing.StartProducer(ctx, "SendGroup", tracing.WorkflowGroup)
	defer func() { tracing.End(span, err) }()

	tracing.SetGroup(span, group, sendConcurrency)
	tracing.Inject(ctx, group.Tasks...)

	// Make sure result backend is defined
	if server.backend == nil {
		return nil, errors.New("Result backend required")
	}

	// Init group
	if err := server.backend.InitGroup(group.GroupUUID, group.GetUUIDs()); err != nil {
		return nil, fmt.Errorf("Init group error: %w", err)
	}

	// Init the tasks Pending state first
	for _, signature := range group.Tasks {
		if err := server.backend.SetStatePending(signature); err != nil {
			return nil, err
		}
	}

	// Before publishing any task, as tasks of a chord share the signature of the callback
	if server.prePublishHandler != nil {
		for _, signature := range group.Tasks {
			server.prePublishHandler(signature)
		}
	}

	var (
		asyncResults = make([]*result.AsyncResult, len(group.Tasks))
		errorsChan   = make(chan error, len(group.Tasks))
		pool         = make(chan struct{}, sendConcurrency)
		wg           sync.WaitGroup
	)
	for i, signature := range group.Tasks {
		if sendConcurrency > 0 {
			pool <- struct{}{}
		}

		wg.Go(func() {
			if sendConcurrency > 0 {
				defer func() { <-pool }()
			}

			if err := server.broker.Publish(ctx, signature); err != nil {
				errorsChan <- fmt.Errorf("Publish message error: %w", err)
				return
			}

			asyncResults[i] = result.NewAsyncResult(signature, server.backend)
		})
	}
	wg.Wait()

	select {
	case err := <-errorsChan:
		return asyncResults, err
	default:
		return asyncResults, nil
	}
}

// SendGroup triggers a group of parallel tasks
func (server *Server) SendGroup(group *tasks.Group, sendConcurrency int) ([]*result.AsyncResult, error) {
	return server.SendGroupWithContext(context.Background(), group, sendConcurrency)
}

// SendChordWithContext will inject the trace context in all the signature headers before publishing it
func (server *Server) SendChordWithContext(ctx context.Context, chord *tasks.Chord, sendConcurrency int) (_ *result.ChordAsyncResult, err error) {
	ctx, span := tracing.StartProducer(ctx, "SendChord", tracing.WorkflowChord, attribute.String("chord.callback.uuid", chord.Callback.UUID))
	defer func() { tracing.End(span, err) }()

	tracing.SetGroup(span, chord.Group, sendConcurrency)
	tracing.Inject(ctx, chord.Callback)

	if _, ok := server.backend.(*null.Backend); ok {
		return nil, ErrChordsNotSupported
	}

	_, err = server.SendGroupWithContext(ctx, chord.Group, sendConcurrency)
	if err != nil {
		return nil, err
	}

	return result.NewChordAsyncResult(
		chord.Group.Tasks,
		chord.Callback,
		server.backend,
	), nil
}

// SendChord triggers a group of parallel tasks with a callback
func (server *Server) SendChord(chord *tasks.Chord, sendConcurrency int) (*result.ChordAsyncResult, error) {
	return server.SendChordWithContext(context.Background(), chord, sendConcurrency)
}

// GetRegisteredTaskNames returns slice of registered task names
func (server *Server) GetRegisteredTaskNames() []string {
	taskNames := make([]string, 0)

	server.registeredTasks.Range(func(key, value any) bool {
		taskNames = append(taskNames, key.(string))
		return true
	})
	return taskNames
}

// scheduleParser parses the standard cron format with an optional field for seconds at the start
var scheduleParser = cron.NewParser(
	cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

// registerPeriodic calls send at the times of the schedule, if this server gets the lock
func (server *Server) registerPeriodic(spec, name string, send func() error) error {
	schedule, err := scheduleParser.Parse(spec)
	if err != nil {
		return err
	}

	server.scheduler.Schedule(schedule, cron.FuncJob(func() {
		err := server.lock.LockWithRetries(utils.GetLockName(name, spec), schedule.Next(time.Now()).UnixNano()-1)
		if err != nil {
			return
		}
		if err := send(); err != nil {
			log.Error("Failed to send periodic task", "name", name, "error", err)
		}
	}))
	return nil
}

// RegisterPeriodicTask register a periodic task which will be triggered periodically
func (server *Server) RegisterPeriodicTask(spec, name string, signature *tasks.Signature) error {
	return server.registerPeriodic(spec, name, func() error {
		_, err := server.SendTask(tasks.CopySignature(signature))
		return err
	})
}

// RegisterPeriodicChain register a periodic chain which will be triggered periodically
func (server *Server) RegisterPeriodicChain(spec, name string, signatures ...*tasks.Signature) error {
	return server.registerPeriodic(spec, name, func() error {
		chain, err := tasks.NewChain(tasks.CopySignatures(signatures...)...)
		if err != nil {
			return err
		}
		_, err = server.SendChain(chain)
		return err
	})
}

// RegisterPeriodicGroup register a periodic group which will be triggered periodically
func (server *Server) RegisterPeriodicGroup(spec, name string, sendConcurrency int, signatures ...*tasks.Signature) error {
	return server.registerPeriodic(spec, name, func() error {
		group, err := tasks.NewGroup(tasks.CopySignatures(signatures...)...)
		if err != nil {
			return err
		}
		_, err = server.SendGroup(group, sendConcurrency)
		return err
	})
}

// RegisterPeriodicChord register a periodic chord which will be triggered periodically
func (server *Server) RegisterPeriodicChord(spec, name string, sendConcurrency int, callback *tasks.Signature, signatures ...*tasks.Signature) error {
	return server.registerPeriodic(spec, name, func() error {
		group, err := tasks.NewGroup(tasks.CopySignatures(signatures...)...)
		if err != nil {
			return err
		}
		chord, err := tasks.NewChord(group, tasks.CopySignature(callback))
		if err != nil {
			return err
		}
		_, err = server.SendChord(chord, sendConcurrency)
		return err
	})
}
