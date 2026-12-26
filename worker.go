package machinery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/RichardKnop/machinery/v2/backends/amqp"
	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/internal/tracing"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/retry"
	"github.com/RichardKnop/machinery/v2/tasks"
)

// maxRetryTimeout is the longest time in seconds to wait before retrying a task. RetryTimeout comes
// from messages, and very large values do not fit into a time.Duration.
const maxRetryTimeout = 365 * 24 * 60 * 60

// noRetriesLeft is the RetryCount of tasks which have used all of their retries. It is not 0,
// as tasks without a RetryCount can be retried without a limit by returning ErrRetryTaskLater.
const noRetriesLeft = -1

// defaultMaxRecoveries is used if the configuration does not have MaxRecoveries
const defaultMaxRecoveries = 3

// Worker represents a single worker process
type Worker struct {
	server            *Server
	ConsumerTag       string
	Concurrency       int
	Queue             string
	errorHandler      func(err error)
	preTaskHandler    func(*tasks.Signature)
	postTaskHandler   func(*tasks.Signature)
	preConsumeHandler func(*Worker) bool
}

var (
	// ErrWorkerQuitGracefully is return when worker quit gracefully
	ErrWorkerQuitGracefully = errors.New("Worker quit gracefully")
	// ErrWorkerQuitGracefully is return when worker quit abruptly
	ErrWorkerQuitAbruptly = errors.New("Worker quit abruptly")
)

// Launch starts a new worker process. The worker subscribes
// to the default queue and processes incoming registered tasks
func (worker *Worker) Launch() error {
	errorsChan := make(chan error)

	worker.LaunchAsync(errorsChan)

	return <-errorsChan
}

// LaunchAsync is a non blocking version of Launch
func (worker *Worker) LaunchAsync(errorsChan chan<- error) {
	cnf := worker.server.GetConfig()
	broker := worker.server.GetBroker()

	// Log some useful information about worker configuration
	queue := worker.Queue
	if queue == "" {
		queue = cnf.DefaultQueue
	}
	settings := []any{"queue", queue}
	// They are empty if the broker or backend was created with addresses or a client instead
	if cnf.Broker != "" {
		settings = append(settings, "broker", RedactURL(cnf.Broker))
	}
	if cnf.ResultBackend != "" {
		settings = append(settings, "result_backend", RedactURL(cnf.ResultBackend))
	}
	if cnf.AMQP != nil {
		settings = append(settings, slog.Group("amqp",
			"exchange", cnf.AMQP.Exchange,
			"exchange_type", cnf.AMQP.ExchangeType,
			"binding_key", cnf.AMQP.BindingKey,
			"prefetch_count", cnf.AMQP.PrefetchCount,
		))
	}
	log.Info("Launching a worker", settings...)
	if cnf.TaskCancellation && worker.server.canceller() == nil {
		log.Warn("Tasks cannot be cancelled", "error", ErrCancellationNotSupported)
	}

	var signalWG sync.WaitGroup
	// Goroutine to start broker consumption and handle retries when broker connection dies
	go func() {
		for {
			retry, err := broker.StartConsuming(worker.ConsumerTag, worker.Concurrency, worker)

			if retry {
				if worker.errorHandler != nil {
					worker.errorHandler(err)
				} else {
					log.Warn("Broker failed", "error", err)
				}
			} else {
				signalWG.Wait()
				errorsChan <- err // stop the goroutine
				return
			}
		}
	}()
	if !cnf.NoUnixSignals {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		var signalsReceived uint

		// Goroutine Handle SIGINT and SIGTERM signals
		go func() {
			for s := range sig {
				log.Warn("Signal received", "signal", s.String())
				signalsReceived++

				if signalsReceived < 2 {
					// After first Ctrl+C start quitting the worker gracefully
					log.Warn("Waiting for running tasks to finish before shutting down")
					signalWG.Add(1)
					go func() {
						worker.Quit()
						errorsChan <- ErrWorkerQuitGracefully
						signalWG.Done()
					}()
				} else {
					// Abort the program when user hits Ctrl+C second time in a row
					errorsChan <- ErrWorkerQuitAbruptly
				}
			}
		}()
	}
}

// CustomQueue returns Custom Queue of the running worker process
func (worker *Worker) CustomQueue() string {
	return worker.Queue
}

// Quit tears down the running worker process. It stops the broker, so all workers of the same
// server are stopped too. Use a server for each worker to stop them separately.
func (worker *Worker) Quit() {
	worker.server.GetBroker().StopConsuming()
}

// Process handles received tasks and triggers success/error callbacks
func (worker *Worker) Process(signature *tasks.Signature) (err error) {
	// If the task is not registered with this worker, do not continue
	// but only return nil as we do not want to restart the worker process
	if !worker.server.IsTaskRegistered(signature.Name) {
		return nil
	}

	taskFunc, err := worker.server.GetRegisteredTask(signature.Name)
	if err != nil {
		return nil
	}

	// Update task state to RECEIVED
	if err = worker.server.GetBackend().SetStateReceived(signature); err != nil {
		return errs.NewErrRequeueTask(fmt.Errorf("Set state to 'received' for task %s returned error: %w", signature.UUID, err))
	}

	// The span belongs to the trace which sent the task. It ends after sending retries and
	// callbacks, which are part of the trace too.
	ctx, span := tracing.StartConsumer(context.Background(), signature)
	defer func() {
		if err != nil && !errors.Is(err, errs.ErrStopTaskDeletion) {
			tracing.Fail(span, err)
		}
		span.End()
	}()

	// After changing the state, as it would show that the task is cancelled otherwise if that
	// happened in between
	if cancelled, err := worker.skipCancelled(signature); cancelled || err != nil {
		return err
	}

	if worker.recoveredTooOften(signature) {
		tracing.Fail(span, tasks.ErrTooManyRecoveries)
		err := worker.taskFailed(ctx, signature, tasks.ErrTooManyRecoveries)
		if err != nil && !errors.Is(err, errs.ErrStopTaskDeletion) {
			return errs.NewErrRequeueTask(err) // it was not run, so this can be repeated
		}
		return err
	}

	// Prepare task for processing
	task, err := tasks.NewWithSignature(taskFunc, signature)
	// if this failed, it means the task is malformed, probably has invalid
	// signature, go directly to task failed without checking whether to retry
	if err != nil {
		if failedErr := worker.taskFailed(ctx, signature, err); failedErr != nil {
			log.Error("Failed to handle failure of a task", "task_uuid", signature.UUID, "error", failedErr)
		}
		return err
	}

	// Tasks with a context.Context as the first argument can use the span and baggage
	task.Context = tasks.ContextWithSignature(ctx, signature)

	// Update task state to STARTED
	if err = worker.server.GetBackend().SetStateStarted(signature); err != nil {
		return errs.NewErrRequeueTask(fmt.Errorf("Set state to 'started' for task %s returned error: %w", signature.UUID, err))
	}

	//Run handler before the task is called
	if worker.preTaskHandler != nil {
		worker.preTaskHandler(signature)
	}

	//Defer run handler for the end of the task
	if worker.postTaskHandler != nil {
		defer worker.postTaskHandler(signature)
	}

	// Call the task
	results, err := task.Call()
	if err != nil {
		signature.Recoveries = 0 // it did not crash the worker, so retries start again

		// If the error is retriable, for example tasks.ErrRetryTaskLater,
		// retry the task after specified duration
		var retriableErr tasks.Retriable
		if errors.As(err, &retriableErr) {
			// There is no limit if RetryCount was never set
			if signature.RetryCount == noRetriesLeft {
				tracing.Fail(span, err)
				return worker.taskFailed(ctx, signature, err)
			}
			span.RecordError(err) // not a failure, the task can be waiting for something
			return worker.retryTaskIn(ctx, signature, retriableErr.RetryIn())
		}

		tracing.Fail(span, err)

		// Otherwise, execute default retry logic based on signature.RetryCount
		// and signature.RetryTimeout values
		if signature.RetryCount > 0 {
			return worker.taskRetry(ctx, signature)
		}

		return worker.taskFailed(ctx, signature, err)
	}

	return worker.taskSucceeded(ctx, signature, results)
}

// skipCancelled returns whether a task is cancelled, and saves this as its state
func (worker *Worker) skipCancelled(signature *tasks.Signature) (bool, error) {
	canceller := worker.server.canceller()
	if canceller == nil {
		return false, nil
	}

	cancelled, err := canceller.CancelledTasks(signature.UUID)
	if err != nil {
		return false, errs.NewErrRequeueTask(fmt.Errorf("Check whether task %s is cancelled error: %w", signature.UUID, err))
	}
	if len(cancelled) == 0 {
		return false, nil
	}

	if err := canceller.SetStateRevoked(signature); err != nil {
		return true, errs.NewErrRequeueTask(fmt.Errorf("Set state to 'revoked' for task %s returned error: %w", signature.UUID, err))
	}
	log.Info("Not running a cancelled task", "task_uuid", signature.UUID, "task", signature.Name)
	return true, nil
}

// recoveredTooOften returns whether a task must not run again, as it may be crashing its workers
func (worker *Worker) recoveredTooOften(signature *tasks.Signature) bool {
	limit := defaultMaxRecoveries
	if cnf := worker.server.GetConfig().Redis; cnf != nil && cnf.MaxRecoveries != 0 {
		limit = cnf.MaxRecoveries
	}
	return limit >= 0 && signature.Recoveries > limit
}

// retryTask decrements RetryCount counter and republishes the task to the queue
func (worker *Worker) taskRetry(ctx context.Context, signature *tasks.Signature) error {
	// Update task state to RETRY
	if err := worker.server.GetBackend().SetStateRetry(signature); err != nil {
		return errs.NewErrRequeueTask(fmt.Errorf("Set state to 'retry' for task %s returned error: %w", signature.UUID, err))
	}

	// Decrement the retry counter, we won't retry again when there are none left
	decrementRetryCount(signature)

	// Increase retry timeout
	signature.RetryTimeout = min(retry.FibonacciNext(signature.RetryTimeout), maxRetryTimeout)

	// Delay task by signature.RetryTimeout seconds
	eta := time.Now().UTC().Add(time.Second * time.Duration(signature.RetryTimeout))
	signature.ETA = &eta

	log.Warn("Task failed, going to retry", "task_uuid", signature.UUID, "task", signature.Name, "retry_in", time.Second*time.Duration(signature.RetryTimeout))

	// Send the task back to the queue
	if _, err := worker.server.SendTaskWithContext(ctx, signature); err != nil {
		return errs.NewErrRequeueTask(err)
	}
	return nil
}

// decrementRetryCount counts a retry, if their number is limited
func decrementRetryCount(signature *tasks.Signature) {
	switch {
	case signature.RetryCount > 1:
		signature.RetryCount--
	case signature.RetryCount == 1:
		signature.RetryCount = noRetriesLeft
	}
}

// taskRetryIn republishes the task to the queue with ETA of now + retryIn.Seconds()
func (worker *Worker) retryTaskIn(ctx context.Context, signature *tasks.Signature, retryIn time.Duration) error {
	// Update task state to RETRY
	if err := worker.server.GetBackend().SetStateRetry(signature); err != nil {
		return errs.NewErrRequeueTask(fmt.Errorf("Set state to 'retry' for task %s returned error: %w", signature.UUID, err))
	}

	decrementRetryCount(signature)

	// Delay task by retryIn duration
	eta := time.Now().UTC().Add(retryIn)
	signature.ETA = &eta

	log.Warn("Task failed, going to retry", "task_uuid", signature.UUID, "task", signature.Name, "retry_in", retryIn)

	// Send the task back to the queue
	if _, err := worker.server.SendTaskWithContext(ctx, signature); err != nil {
		return errs.NewErrRequeueTask(err)
	}
	return nil
}

// taskSucceeded updates the task state and triggers success callbacks or a
// chord callback if this was the last task of a group with a chord callback
func (worker *Worker) taskSucceeded(ctx context.Context, signature *tasks.Signature, taskResults []*tasks.TaskResult) error {
	// Update task state to SUCCESS
	if err := worker.server.GetBackend().SetStateSuccess(signature, taskResults); err != nil {
		return fmt.Errorf("Set state to 'success' for task %s returned error: %w", signature.UUID, err)
	}

	// Log human readable results of the processed task
	var debugResults = "[]"
	results, err := tasks.ReflectTaskResults(taskResults)
	if err != nil {
		log.Warn("Failed to read results of a task", "task_uuid", signature.UUID, "error", err)
	} else {
		debugResults = tasks.HumanReadableResults(results)
	}
	log.Debug("Processed task", "task_uuid", signature.UUID, "task", signature.Name, "results", debugResults)

	// Trigger success callbacks

	for _, successTask := range signature.OnSuccess {
		if !signature.Immutable {
			// Pass results of the task to success callbacks
			for _, taskResult := range taskResults {
				successTask.Args = append(successTask.Args, tasks.Arg{
					Type:  taskResult.Type,
					Value: taskResult.Value,
				})
			}
		}

		if _, err := worker.server.SendTaskWithContext(ctx, successTask); err != nil {
			log.Error("Failed to send success callback", "task_uuid", signature.UUID, "callback", successTask.Name, "error", err)
		}
	}

	// If the task was not part of a group, just return
	if signature.GroupUUID == "" {
		return nil
	}

	// There is no chord callback, just return
	if signature.ChordCallback == nil {
		return nil
	}

	// Check if all task in the group has completed
	groupCompleted, err := worker.server.GetBackend().GroupCompleted(
		signature.GroupUUID,
		signature.GroupTaskCount,
	)
	if err != nil {
		return fmt.Errorf("Completed check for group %s returned error: %w", signature.GroupUUID, err)
	}

	// If the group has not yet completed, just return
	if !groupCompleted {
		return nil
	}

	// Trigger chord callback
	shouldTrigger, err := worker.server.GetBackend().TriggerChord(signature.GroupUUID)
	if err != nil {
		return fmt.Errorf("Triggering chord for group %s returned error: %w", signature.GroupUUID, err)
	}

	// Chord has already been triggered
	if !shouldTrigger {
		return nil
	}

	// Get task states
	taskStates, err := worker.server.GetBackend().GroupTaskStates(
		signature.GroupUUID,
		signature.GroupTaskCount,
	)
	if errors.Is(err, amqp.ErrGroupStatesConsumed) {
		// Tasks finished at the same time, the worker reading their states triggers the chord
		log.Debug("Chord is triggered by another task", "group_uuid", signature.GroupUUID)
		return nil
	}
	if err != nil {
		log.Error("Failed to get task states of a group, the chord may not be triggered",
			"group_uuid", signature.GroupUUID,
			"task_count", signature.GroupTaskCount,
			"error", err,
		)
		return nil
	}

	// Defer purging of group meta queue if we are using AMQP backend
	if worker.hasAMQPBackend() {
		defer func() {
			if err := worker.server.GetBackend().PurgeGroupMeta(signature.GroupUUID); err != nil {
				log.Warn("Failed to purge meta data of a group", "group_uuid", signature.GroupUUID, "error", err)
			}
		}()
	}

	// Append group tasks' return values to chord task if it's not immutable
	for _, taskState := range taskStates {
		if !taskState.IsSuccess() {
			return nil
		}

		if !signature.ChordCallback.Immutable {
			// Pass results of the task to the chord callback
			for _, taskResult := range taskState.Results {
				signature.ChordCallback.Args = append(signature.ChordCallback.Args, tasks.Arg{
					Type:  taskResult.Type,
					Value: taskResult.Value,
				})
			}
		}
	}

	// Send the chord task
	_, err = worker.server.SendTaskWithContext(ctx, signature.ChordCallback)
	if err != nil {
		return err
	}

	return nil
}

// taskFailed updates the task state and triggers error callbacks
func (worker *Worker) taskFailed(ctx context.Context, signature *tasks.Signature, taskErr error) error {
	// Update task state to FAILURE
	if err := worker.server.GetBackend().SetStateFailure(signature, taskErr.Error()); err != nil {
		return fmt.Errorf("Set state to 'failure' for task %s returned error: %w", signature.UUID, err)
	}

	if worker.errorHandler != nil {
		worker.errorHandler(taskErr)
	} else {
		log.Error("Failed processing task", "task_uuid", signature.UUID, "task", signature.Name, "error", taskErr)
	}

	// Trigger error callbacks
	for _, errorTask := range signature.OnError {
		// Pass error as a first argument to error callbacks
		args := append([]tasks.Arg{{
			Type:  "string",
			Value: taskErr.Error(),
		}}, errorTask.Args...)
		errorTask.Args = args
		if _, err := worker.server.SendTaskWithContext(ctx, errorTask); err != nil {
			log.Error("Failed to send error callback", "task_uuid", signature.UUID, "callback", errorTask.Name, "error", err)
		}
	}

	if signature.StopTaskDeletionOnError {
		return errs.ErrStopTaskDeletion
	}

	return nil
}

// Returns true if the worker uses AMQP backend
func (worker *Worker) hasAMQPBackend() bool {
	_, ok := worker.server.GetBackend().(*amqp.Backend)
	return ok
}

// SetErrorHandler sets a custom error handler for task errors
// A default behavior is just to log the error after all the retry attempts fail
func (worker *Worker) SetErrorHandler(handler func(err error)) {
	worker.errorHandler = handler
}

// SetPreTaskHandler sets a custom handler func before a job is started
func (worker *Worker) SetPreTaskHandler(handler func(*tasks.Signature)) {
	worker.preTaskHandler = handler
}

// SetPostTaskHandler sets a custom handler for the end of a job
func (worker *Worker) SetPostTaskHandler(handler func(*tasks.Signature)) {
	worker.postTaskHandler = handler
}

// SetPreConsumeHandler sets a custom handler for the end of a job
func (worker *Worker) SetPreConsumeHandler(handler func(*Worker) bool) {
	worker.preConsumeHandler = handler
}

// GetServer returns server
func (worker *Worker) GetServer() *Server {
	return worker.server
}

func (worker *Worker) PreConsumeHandler() bool {
	if worker.preConsumeHandler == nil {
		return true
	}

	return worker.preConsumeHandler(worker)
}

// RedactURL removes credentials, and everything after the host. If there are several URLs or
// credentials with special characters, only the last host is returned.
func RedactURL(urlString string) string {
	u, err := url.Parse(urlString)
	if err == nil && u.Host != "" && !strings.Contains(u.Path, "@") {
		return fmt.Sprintf("%s://%s", u.Scheme, u.Host)
	}

	// Not a URL, for example password@host:port, which the Redis broker and backend support
	scheme, address, found := strings.Cut(urlString, "://")
	if !found {
		scheme, address = "", urlString
	}
	address = address[strings.LastIndex(address, "@")+1:]
	address, _, _ = strings.Cut(address, "/")
	if scheme == "" {
		return address
	}
	return scheme + "://" + address
}
