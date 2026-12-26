package redis

import (
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/log"
)

// Without a lease, a task is removed from Redis when a worker receives it, and lost if the worker
// crashes. With a lease, it is moved to a list of the worker instead, and removed once it has
// finished. If a worker does not renew its lease, others return the tasks in its list to the queue.
//
// These keys are used for each queue, see leaseKeyPrefix:
//
//	<prefix>:processing:<worker>  list of the tasks a worker has received
//	<prefix>:workers              sorted set of workers, by the time their lease expires
//	<prefix>:recovery             set while one of the workers looks for expired leases

const (
	// nowScript sets now to the time of the server in milliseconds, as clocks of workers can differ
	nowScript = `
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)`

	renewScript = nowScript + `
return redis.call('ZADD', KEYS[1], now + ARGV[2], ARGV[1])`

	// expiredScript returns workers with an expired lease. Only one worker at a time gets them.
	expiredScript = nowScript + `
if not redis.call('SET', KEYS[2], 1, 'NX', 'PX', ARGV[1]) then return {} end
return redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now)`

	// recoverScript returns one task of a worker to the front of the queue, replacing its message.
	// The result is -1 if the lease was renewed. The task is added first, as Redis does not undo
	// changes if a command fails.
	recoverScript = nowScript + `
local expires = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not expires or tonumber(expires) > now then return -1 end
if not redis.call('LPOS', KEYS[2], ARGV[2]) then return 0 end
redis.call('LPUSH', KEYS[3], ARGV[3])
redis.call('LREM', KEYS[2], -1, ARGV[2])
return 1`

	// forgetScript removes a worker some time after its lease has expired, as a task it was still
	// waiting for can be moved to its list until then
	forgetScript = nowScript + `
local expires = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not expires or expires + ARGV[2] > now or redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
return redis.call('ZREM', KEYS[1], ARGV[1])`

	// closeScript returns the tasks of a worker which has stopped to the front of the queue, in the
	// same order, and ends its lease
	closeScript = nowScript + `
local count = 0
while redis.call('LMOVE', KEYS[2], KEYS[3], 'RIGHT', 'LEFT') do count = count + 1 end
redis.call('ZADD', KEYS[1], now, ARGV[1])
return count`

	finishScript = `return redis.call('LREM', KEYS[1], 1, ARGV[1])`

	// returnScript returns a task to the queue using LPUSH or RPUSH, if the worker still has it
	returnScript = `
if not redis.call('LPOS', KEYS[1], ARGV[1]) then return 0 end
redis.call(ARGV[2], KEYS[2], ARGV[1])
redis.call('LREM', KEYS[1], 1, ARGV[1])
return 1`

	// forgetPeriod is how long a worker is kept after its lease has expired. It has to be longer
	// than receiving a task can take.
	forgetPeriod = 10 * time.Minute
)

// errRequeued is returned after processing a message which was returned to the queue already
var errRequeued = errors.New("Message was requeued")

// stringsFunc runs a command which returns a list of strings
type stringsFunc func(command string, args ...any) ([]string, error)

// workerLease keeps the tasks received by a worker in Redis until they have finished
type workerLease struct {
	eval     evalFunc
	strings  stringsFunc
	id       string
	period   time.Duration
	stopChan chan struct{}
	stopped  chan struct{}

	queue, processing, workers, recovery string // keys

	mu        sync.Mutex
	renewed   time.Time      // the lease is valid for period after that
	known     map[string]int // tasks which were received, and are still in the processing list
	finished  []string       // known tasks which could not be removed yet
	receiving bool
	received  int            // how often receiving has ended
	unknown   map[string]int // tasks in the processing list which are not known, with the value of received
}

// leaseKeyPrefix returns a prefix for keys which Redis Cluster stores together with the queue. They
// have to be in the same slot, which depends on the part of a key in braces, if there is one.
func leaseKeyPrefix(queue string) string {
	if _, tag, found := strings.Cut(queue, "{"); found && strings.Index(tag, "}") > 0 {
		return queue
	}
	return "{" + queue + "}"
}

func newWorkerLease(eval evalFunc, strings stringsFunc, queue string, period time.Duration) *workerLease {
	id := uuid.NewString()
	prefix := leaseKeyPrefix(queue)
	return &workerLease{
		eval:       eval,
		strings:    strings,
		id:         id,
		period:     period,
		stopChan:   make(chan struct{}),
		stopped:    make(chan struct{}),
		queue:      queue,
		processing: prefix + ":processing:" + id,
		workers:    prefix + ":workers",
		recovery:   prefix + ":recovery",
		known:      make(map[string]int),
		unknown:    make(map[string]int),
	}
}

// renew extends the lease
func (l *workerLease) renew() error {
	start := time.Now()
	if _, err := l.eval(renewScript, []string{l.workers}, l.id, l.period.Milliseconds()); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.renewed = start
	return nil
}

// receive moves a task to the processing list by calling move, which can return no task
func (l *workerLease) receive(move func(queue, processing string) ([]byte, error)) ([]byte, error) {
	l.mu.Lock()
	expired := time.Since(l.renewed) >= l.period
	l.mu.Unlock()
	if expired {
		// Other workers do not look for tasks of a worker they have forgotten
		if err := l.renew(); err != nil {
			return nil, err
		}
	}

	l.mu.Lock()
	l.receiving = true
	l.mu.Unlock()

	task, err := move(l.queue, l.processing)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.receiving = false
	l.received++
	if err == nil && len(task) > 0 {
		l.known[string(task)]++
	}
	return task, err
}

// forget is called when a task is not in the processing list any more. If it still is, it is
// returned to the queue later.
func (l *workerLease) forget(task string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.known[task]--; l.known[task] <= 0 {
		delete(l.known, task)
	}
}

// finish removes a task which does not have to run again
func (l *workerLease) finish(task string) {
	if err := l.remove(task); err != nil {
		log.Warn("Failed to remove a finished task, trying again later", "error", err)
		l.mu.Lock()
		defer l.mu.Unlock()
		l.finished = append(l.finished, task)
	}
}

func (l *workerLease) remove(task string) error {
	removed, err := l.eval(finishScript, []string{l.processing}, task)
	if err != nil {
		return err
	}
	l.forget(task)
	if removed == 0 {
		log.Warn("The lease of the worker expired while running a task, it can run again", "message", task)
	}
	return nil
}

// removeFinished tries again to remove finished tasks
func (l *workerLease) removeFinished() error {
	l.mu.Lock()
	finished := l.finished
	l.finished = nil
	l.mu.Unlock()

	for i, task := range finished {
		if err := l.remove(task); err != nil {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.finished = append(l.finished, finished[i:]...)
			return err
		}
	}
	return nil
}

// requeue returns a task to the end of the queue. If that fails, it is tried again later.
func (l *workerLease) requeue(task string) {
	if _, err := l.eval(returnScript, []string{l.processing, l.queue}, task, "RPUSH"); err != nil {
		log.Warn("Failed to requeue a task, trying again later", "error", err)
	}
	l.forget(task)
}

// recoverTasks returns tasks of workers with an expired lease to the queue
func (l *workerLease) recoverTasks() error {
	// Workers do this every l.interval(), so there is always one which can
	ids, err := l.strings("EVAL", expiredScript, 2, l.workers, l.recovery, (l.interval() / 2).Milliseconds())
	if err != nil {
		return err
	}
	for _, id := range ids {
		processing := leaseKeyPrefix(l.queue) + ":processing:" + id
		count, err := l.recoverWorker(id, processing)
		if count > 0 {
			log.Warn("Requeued tasks of a worker which has crashed or lost its connection", "queue", l.queue, "count", count)
		}
		if err != nil {
			return err
		}
		if _, err := l.eval(forgetScript, []string{l.workers, processing}, id, forgetPeriod.Milliseconds()); err != nil {
			return err
		}
	}
	return nil
}

// recoverWorker returns tasks of a worker to the front of the queue in the same order, and their number
func (l *workerLease) recoverWorker(id, processing string) (int, error) {
	received, err := l.strings("LRANGE", processing, 0, -1)
	if err != nil {
		return 0, err
	}

	count := 0
	for _, task := range slices.Backward(received) {
		result, err := l.eval(recoverScript, []string{l.workers, processing, l.queue}, id, task, countRecovery(task))
		if err != nil {
			return count, err
		}
		if result < 0 {
			return count, nil // the worker is running after all
		}
		count += int(result)
	}
	return count, nil
}

// countRecovery increases the Recoveries of a task. Everything else is kept, including fields which
// only newer versions know.
func countRecovery(task string) string {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(task), &fields); err != nil || fields == nil {
		return task // workers report it
	}
	recoveries := 0
	if value, ok := fields["Recoveries"]; ok {
		if err := json.Unmarshal(value, &recoveries); err != nil {
			return task
		}
	}
	fields["Recoveries"] = json.RawMessage(strconv.Itoa(recoveries + 1))
	counted, err := json.Marshal(fields)
	if err != nil {
		return task
	}
	return string(counted)
}

// requeueUnknown returns tasks to the queue which are in the processing list, but which the worker
// does not know about. Redis can move a task without the worker getting the reply.
func (l *workerLease) requeueUnknown() error {
	processing, err := l.strings("LRANGE", l.processing, 0, -1)
	if err != nil {
		return err
	}

	for _, task := range l.findUnknown(processing) {
		returned, err := l.eval(returnScript, []string{l.processing, l.queue}, task, "LPUSH")
		if err != nil {
			return err
		}
		if returned > 0 {
			log.Warn("Requeued a task which was not received completely", "queue", l.queue)
		}
	}
	return nil
}

// findUnknown returns tasks which were unknown the last time too. The reply can still be on its way
// the first time, so receiving has to end in between.
func (l *workerLease) findUnknown(processing []string) []string {
	counts := make(map[string]int, len(processing))
	for _, task := range processing {
		counts[task]++
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	var found []string
	unknown := make(map[string]int)
	for task, count := range counts {
		if count <= l.known[task] {
			continue
		}
		received, seen := l.unknown[task]
		switch {
		case !seen:
			unknown[task] = l.received
		case l.received > received || !l.receiving:
			found = append(found, task)
		default:
			unknown[task] = received
		}
	}
	l.unknown = unknown
	return found
}

// interval is how often the lease is renewed. A few attempts can fail before it expires.
func (l *workerLease) interval() time.Duration {
	return l.period / 3
}

// run renews the lease until it is closed
func (l *workerLease) run() {
	defer close(l.stopped)

	ticker := time.NewTicker(l.interval())
	defer ticker.Stop()
	for {
		for _, step := range []func() error{l.renew, l.removeFinished, l.recoverTasks, l.requeueUnknown} {
			if err := step(); err != nil {
				log.Warn("Failed to update the lease of a worker", "queue", l.queue, "error", err)
				break
			}
		}

		select {
		case <-l.stopChan:
			return
		case <-ticker.C:
		}
	}
}

// close ends the lease. All tasks have to be finished or requeued before, those left are returned.
func (l *workerLease) close() {
	close(l.stopChan)
	<-l.stopped

	err := l.removeFinished()
	if err == nil {
		_, err = l.eval(closeScript, []string{l.workers, l.processing, l.queue}, l.id)
	}
	if err != nil {
		log.Warn("Failed to end the lease of a worker, it will expire", "queue", l.queue, "error", err)
	}
}

// workerLeases has the lease of each worker. They are kept when consuming is started again after an
// error, as tasks can still be running.
type workerLeases struct {
	mu     sync.Mutex
	leases map[any]*workerLease
}

// start returns the lease of a worker, or nil if leases are not used
func (w *workerLeases) start(cnf *config.Config, worker any, queue string, eval evalFunc, strings stringsFunc) (*workerLease, error) {
	if cnf.Redis == nil || cnf.Redis.WorkerLease <= 0 {
		return nil, nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if lease, ok := w.leases[worker]; ok {
		return lease, nil
	}

	lease := newWorkerLease(eval, strings, queue, time.Duration(cnf.Redis.WorkerLease)*time.Second)
	if err := lease.renew(); err != nil {
		return nil, err
	}
	go lease.run()
	if w.leases == nil {
		w.leases = make(map[any]*workerLease)
	}
	w.leases[worker] = lease
	return lease, nil
}

// get returns the lease of a worker, or nil if there is none
func (w *workerLeases) get(worker any) *workerLease {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.leases[worker]
}

// close ends all leases
func (w *workerLeases) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, lease := range w.leases {
		lease.close()
	}
	w.leases = nil
}
