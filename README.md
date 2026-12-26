[1]: https://raw.githubusercontent.com/RichardKnop/assets/master/machinery/example_worker.png
[2]: https://raw.githubusercontent.com/RichardKnop/assets/master/machinery/example_worker_receives_tasks.png

## Machinery

Machinery is an asynchronous task queue/job queue based on distributed message passing.

[![CI](https://github.com/RichardKnop/machinery/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/RichardKnop/machinery/actions/workflows/ci.yml)
[![Donate Bitcoin](https://img.shields.io/badge/donate-bitcoin-orange.svg)](https://richardknop.com/#donate)

---

* [First Steps](#first-steps)
* [Configuration](#configuration)
  * [Brokers](#brokers)
  * [Result Backends](#result-backends)
  * [Locks](#locks)
  * [Eager Mode](#eager-mode)
  * [DefaultQueue](#defaultqueue)
  * [ResultsExpireIn](#resultsexpirein)
  * [AMQP Settings](#amqp-settings)
  * [Redis Settings](#redis-settings)
* [Custom Logger](#custom-logger)
* [Tracing](#tracing)
* [Server](#server)
* [Workers](#workers)
  * [Unavailable Result Backend](#unavailable-result-backend)
  * [Crashed Workers](#crashed-workers)
* [Tasks](#tasks)
  * [Registering Tasks](#registering-tasks)
  * [Signatures](#signatures)
  * [Supported Types](#supported-types)
  * [Sending Tasks](#sending-tasks)
  * [Delayed Tasks](#delayed-tasks)
  * [Retry Tasks](#retry-tasks)
  * [Cancel Tasks](#cancel-tasks)
  * [Get Pending Tasks](#get-pending-tasks)
  * [Keeping Results](#keeping-results)
  * [Error Handling](#error-handling)
* [Workflows](#workflows)
  * [Groups](#groups)
  * [Chords](#chords)
  * [Chains](#chains)
* [Periodic Tasks & Workflows](#periodic-tasks--workflows)
  * [Periodic Tasks](#periodic-tasks)
  * [Periodic Groups](#periodic-groups)
  * [Periodic Chains](#periodic-chains)
  * [Periodic Chords](#periodic-chords)
* [Upgrading](#upgrading)
  * [From v2.5](#from-v25)
  * [From v2.4.0](#from-v240)
  * [From v2.3.0](#from-v230)
  * [From v2.2.0](#from-v220)
  * [From v2.1.0](#from-v210)
  * [From v2.0.16 or older](#from-v2016-or-older)
* [Development](#development)
  * [Testing](#testing)
* [License](#license)

### First Steps

To install machinery:

```sh
go get github.com/RichardKnop/machinery/v2
```

Go 1.26 or newer is required. If you are upgrading, see [Upgrading](#upgrading).

> **Still using v1?** It is no longer maintained and its code is not in the master branch anymore, but it keeps working if your project uses a release instead of master: `go get github.com/RichardKnop/machinery@v1.10.8`

First, you will need to define some tasks. Look at sample tasks in `example/tasks/tasks.go` to see a few examples.

Second, you will need to launch a worker process with one of these commands:

```sh
go run ./example/amqp worker
go run ./example/redigo worker    # Redis with redigo driver
go run ./example/go-redis worker  # Redis with Go Redis driver
```

![Example worker][1]

Finally, once you have a worker running and waiting for tasks to consume, send some tasks with one of these commands:

```sh
go run ./example/amqp send
go run ./example/redigo send    # Redis with redigo driver
go run ./example/go-redis send  # Redis with Go Redis driver
```

You will be able to see the tasks being processed asynchronously by the worker:

![Example worker receives tasks][2]

### Configuration

The [config](/config/config.go) package has convenience methods for loading configuration from environment variables or a YAML file. For example, load configuration from environment variables:

```go
cnf, err := config.NewFromEnvironment()
```

Or load from YAML file:

```go
cnf, err := config.NewFromYaml("config.yml", false)
```

The second argument enables reloading the file every 10 seconds. This is deprecated, always use `false`. It is not safe while the configuration is being used, discards settings made in code, and most settings are only read when starting. Restart the application to change its configuration instead.

The configuration is passed to the constructors of the broker, the result backend and the server. Only AMQP, AWS SQS and MongoDB are located using the `Broker` and `ResultBackend` URLs of the configuration. The others take their address as arguments of their constructor.

#### Brokers

A broker delivers tasks to workers. Only trusted applications should be able to send messages to the broker. Anyone who can do so can run all registered tasks, with any arguments. Set a password, and do not make the broker available to other networks.

These brokers are available, in packages under `github.com/RichardKnop/machinery/v2/brokers`:

##### AMQP Broker

Set `Broker` to a URL in the format `amqp://[username:password@]host[:port]`, and configure the [AMQP settings](#amqp-settings):

```go
cnf := &config.Config{
  Broker:       "amqp://guest:guest@localhost:5672/",
  DefaultQueue: "machinery_tasks",
  AMQP: &config.AMQPConfig{
    Exchange:     "machinery_exchange",
    ExchangeType: "direct",
    BindingKey:   "machinery_task",
  },
}
broker := amqpbroker.New(cnf)
```

`Broker` can contain several URLs, separated by the string in the `MultipleBrokerSeparator` field.

##### Redis Broker

There are two implementations, using different drivers. `NewGR` uses [go-redis](https://github.com/redis/go-redis), and supports Redis Sentinel and Cluster:

```go
broker := redisbroker.NewGR(cnf, []string{"localhost:6379"}, 0)
```

The last argument is the database number. If a password is needed, add it to the first address, e.g. `password@localhost:6379` or `username:password@localhost:6379`.

`New` uses [redigo](https://github.com/gomodule/redigo), and supports connecting to a socket:

```go
// Arguments are host, username, password, path to a socket (replaces the host if set) and database number
broker := redisbroker.New(cnf, "localhost:6379", "", "", "", 0)
```

##### AWS SQS

Set `Broker` to a URL in the format `https://sqs.us-east-2.amazonaws.com/123456789012`, without the queue name:

```go
cnf := &config.Config{
  Broker:       "https://sqs.us-east-2.amazonaws.com/123456789012",
  DefaultQueue: "machinery_tasks",
}
broker, err := sqsbroker.New(cnf)
```

By default, the region and credentials are loaded from the environment, see [AWS SDK docs](https://docs.aws.amazon.com/sdk-for-go/v2/developer-guide/configure-gosdk.html). You can also use your own client and change how messages are received:

```go
import (
  "context"

  "github.com/RichardKnop/machinery/v2/config"
  "github.com/aws/aws-sdk-go-v2/service/sqs"

  sqsbroker "github.com/RichardKnop/machinery/v2/brokers/sqs"
  awsconfig "github.com/aws/aws-sdk-go-v2/config"
)

awsCnf, err := awsconfig.LoadDefaultConfig(context.Background(), awsconfig.WithRegion("YOUR_AWS_REGION"))
if err != nil {
  // do something with the error
}

visibilityTimeout := 20
cnf := &config.Config{
  Broker:       "YOUR_SQS_URL",
  DefaultQueue: "machinery_tasks",
  SQS: &config.SQSConfig{
    Client: sqs.NewFromConfig(awsCnf),
    // In seconds. The visibility timeout of the queue is used if this is nil, see
    // https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html
    VisibilityTimeout: &visibilityTimeout,
    // Keep extending the visibility timeout while a task is running
    VisibilityHeartBeat: true,
    // Long polling, in seconds. SQS allows 20 at most
    WaitTimeSeconds: 20,
  },
}
broker, err := sqsbroker.New(cnf)
```

##### GCP Pub/Sub

`DefaultQueue` is the name of the topic. The topic and the subscription have to exist:

```go
cnf := &config.Config{DefaultQueue: "YOUR_PUBSUB_TOPIC_NAME"}
broker, err := pubsubbroker.New(cnf, "YOUR_GCP_PROJECT_ID", "YOUR_PUBSUB_SUBSCRIPTION_NAME")
```

To use a manually configured Pub/Sub client:

```go
import (
  "context"

  "cloud.google.com/go/pubsub/v2"
  "github.com/RichardKnop/machinery/v2/config"
)

pubsubClient, err := pubsub.NewClient(context.Background(), "YOUR_GCP_PROJECT_ID")
if err != nil {
  // do something with the error
}

cnf := &config.Config{
  DefaultQueue: "YOUR_PUBSUB_TOPIC_NAME",
  GCPPubSub: &config.GCPPubSubConfig{
    Client: pubsubClient,
  },
}
```

#### Result Backends

A result backend keeps task states and results. These are available, in packages under `github.com/RichardKnop/machinery/v2/backends`:

##### Redis Backend

Constructors take the same arguments as those of the [Redis broker](#redis-broker):

```go
backend := redisbackend.NewGR(cnf, []string{"localhost:6379"}, 0)
```

##### Memcache

```go
backend := memcachebackend.New(cnf, []string{"10.0.0.1:11211", "10.0.0.2:11211"})
```

##### AMQP Backend

Set `ResultBackend` to a URL in the same format as for the [AMQP broker](#amqp-broker), and configure the [AMQP settings](#amqp-settings):

```go
backend := amqpbackend.New(cnf)
```

> Keep in mind AMQP is not recommended as a result backend. See [Keeping Results](#keeping-results)

##### MongoDB

Set `ResultBackend` to a [MongoDB connection string](https://www.mongodb.com/docs/manual/reference/connection-string/), e.g. `mongodb://localhost:27017/taskresults`:

```go
backend, err := mongobackend.New(cnf)
```

MongoDB 4.4 or newer is required. To use your own client, set it in the `MongoDB` field of the configuration. It has to be a client of `go.mongodb.org/mongo-driver/v2`.

##### DynamoDB

```go
backend, err := dynamodbbackend.New(cnf)
```

Two tables have to be created first. Their names are configured using the `DynamoDB` field, or in YAML:

```yaml
dynamodb:
  task_states_table: 'task_states'
  group_metas_table: 'group_metas'
```

* `TaskStatesTable`: table for task states, its primary key has to be `TaskUUID`
* `GroupMetasTable`: table for group metadata, its primary key has to be `GroupUUID`

The region and credentials are loaded from the environment, unless you set your own client in the `Client` field.

To delete expired records automatically, enable time to live (TTL) for the `TTL` attribute of these tables. Machinery sets it based on `ResultsExpireIn`. See [DynamoDB docs](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/howitworks-ttl.html) for more information.

#### Locks

Locks make sure that only one server sends a [periodic task](#periodic-tasks--workflows) when several of them have registered it. If you only have one server, use the eager lock:

```go
lock := eagerlock.New()
```

Otherwise use the Redis one. The last argument is how many times to try again if another server holds the lock:

```go
lock := redislock.New(cnf, []string{"localhost:6379"}, 0, 3)
```

#### Eager Mode

The `eager` broker runs tasks straight away in the process sending them, which is useful in tests. The `eager` backend keeps results in memory, and the `null` backend does not keep them at all, so it does not support chords.

#### DefaultQueue

Default queue name, e.g. `machinery_tasks`.

#### ResultsExpireIn

How long to store task results for in seconds. Defaults to `3600` (1 hour).

#### AMQP Settings

* `Exchange`: exchange name, e.g. `machinery_exchange`
* `ExchangeType`: exchange type, e.g. `direct`
* `QueueDeclareArgs`: an optional map of additional arguments used when declaring an AMQP queue
* `QueueBindingArgs`: an optional map of additional arguments used when binding to an AMQP queue
* `BindingKey`: the queue is bound to the exchange with this key, e.g. `machinery_task`
* `PrefetchCount`: how many tasks to prefetch (set to `1` if you have long running tasks)
* `AutoDelete`: whether the queue for delayed and retried tasks is deleted once it is no longer used
* `DelayedQueue`: name of the queue used for delayed and retried tasks (if empty, such queues are created and deleted automatically)

#### Redis Settings

See `RedisConfig` in the [config](/config/config.go) package.

### Custom Logger

Logs are written using the default logger of [`log/slog`](https://pkg.go.dev/log/slog), so they follow the configuration of your application. For example, to write all logs as JSON, including debug logs:

```go
slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug})))
```

Details such as task UUIDs and errors are logged as attributes, for example `task_uuid`, `group_uuid`, `queue` and `error`.

To use another `*slog.Logger` for Machinery only, call `SetSlog` of the `github.com/RichardKnop/machinery/v2/log` package:

```go
log.SetSlog(logger.With("component", "machinery"))
```

Other logging libraries can be used with a `slog` handler, for example [`zapslog`](https://pkg.go.dev/go.uber.org/zap/exp/zapslog) for `zap`.

Loggers set with `log.Set`, `log.SetError` and similar functions still work and get attributes as text, but these functions are deprecated, as are `log.INFO`, `log.ERROR` and the other loggers of each level.

### Tracing

Machinery creates [OpenTelemetry](https://opentelemetry.io/docs/languages/go/) spans for sending and running tasks. It uses the global tracer provider and propagator, so set them in all applications sending or running tasks. Without them, there are no traces:

```go
otel.SetTracerProvider(tracerProvider) // exports spans, see the OpenTelemetry documentation
otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
  propagation.TraceContext{},
  propagation.Baggage{},
))
```

Use `SendTaskWithContext`, `SendChainWithContext`, `SendGroupWithContext` or `SendChordWithContext` to continue the trace of a context. All tasks of a workflow, their retries and callbacks are part of the same trace. Tasks with a `context.Context` as the first argument can create spans and read baggage using it.

The trace is sent in the `Headers` of tasks.

### Server

A Machinery library must be instantiated before use. The way this is done is by creating a `Server` instance. `Server` is a base object which stores Machinery configuration and registered tasks. E.g.:

```go
import (
  "github.com/RichardKnop/machinery/v2"
  "github.com/RichardKnop/machinery/v2/config"

  amqpbackend "github.com/RichardKnop/machinery/v2/backends/amqp"
  amqpbroker "github.com/RichardKnop/machinery/v2/brokers/amqp"
  eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

cnf := &config.Config{
  Broker:        "amqp://guest:guest@localhost:5672/",
  DefaultQueue:  "machinery_tasks",
  ResultBackend: "amqp://guest:guest@localhost:5672/",
  AMQP: &config.AMQPConfig{
    Exchange:     "machinery_exchange",
    ExchangeType: "direct",
    BindingKey:   "machinery_task",
  },
}

broker := amqpbroker.New(cnf)
backend := amqpbackend.New(cnf)
lock := eagerlock.New()
server := machinery.NewServer(cnf, broker, backend, lock)
```

The broker, result backend and lock are passed to the server, so only dependencies of those you use are compiled into your application. See [Configuration](#configuration) for those available.

### Workers

In order to consume tasks, you need to have one or more workers running. All you need to run a worker is a `Server` instance with registered tasks. E.g.:

```go
worker := server.NewWorker("worker_name", 10)
err := worker.Launch()
if err != nil {
  // do something with the error
}
```

Each worker will only consume registered tasks. For each task on the queue the Worker.Process() method will be run
in a goroutine. Use the second parameter of `server.NewWorker` to limit the number of concurrently running Worker.Process()
calls (per worker). Example: 1 will serialize task execution while 0 makes the number of concurrently executed tasks unlimited (default).

#### Unavailable Result Backend

A worker saves the state of a task before running it. If that fails, for example because the result backend is not available, the task is not run and returned to its queue. The same happens if a failed task cannot be sent again to retry it. In this case it runs again without waiting for its `RetryTimeout`, and the attempt is not counted. AMQP and Redis workers wait for a second before continuing.

* Tasks can run more than once, so running them again should be safe.
* If a task has finished, but its result cannot be saved, AMQP and Redis workers do not run it again. SQS and Pub/Sub deliver it again.
* Quorum queues of RabbitMQ limit how often a message is delivered, by default to 20 times since RabbitMQ 4.0. After that the task is dropped, or moved to a dead letter exchange. Increase `delivery-limit` in a policy to survive longer outages.

#### Crashed Workers

If a worker crashes, for example because it runs out of memory, the tasks it was running are delivered to another worker. Redis workers only do this if you set `WorkerLease`, otherwise these tasks are lost:

```go
Redis: &config.RedisConfig{
  WorkerLease: 30, // seconds
},
```

Tasks then stay in Redis while they are running. Workers renew their lease every third of this time, and if one does not, the others return its tasks to the front of the queue. With 30 seconds, this takes up to about 40 seconds after a crash.

* Redis 6.2 or newer is required.
* Tasks can run for longer than the lease.
* Tasks can run more than once, for example if a worker loses its connection to Redis for longer than the lease. Running them again should be safe.
* Set it for all workers of a queue. Those without it still lose their tasks, and do not recover those of others. Applications which only send tasks do not need it.
* At least one worker of the same queue has to be running to recover tasks.
* A task is run again up to 3 times after its worker has crashed. Then it fails with `tasks.ErrTooManyRecoveries`, and its error callbacks are sent, as it may be the reason for the crashes. All tasks a worker was running are counted, as it is not known which one crashed it. Change the limit using `MaxRecoveries`, for example if long tasks are often interrupted by replacing servers. There is no limit if it is negative.
* If you restrict Redis commands using ACLs, allow workers to use `BLMOVE`, `EXISTS`, `LMOVE`, `LPOS`, `LPUSH`, `LRANGE`, `LREM`, `SET`, `TIME`, `ZADD`, `ZRANGEBYSCORE`, `ZREM`, `ZSCORE`, `EVAL` and `EVALSHA`. Additional keys start with the name of the queue in braces, for example `{machinery_tasks}:workers`.

### Tasks

Tasks are a building block of Machinery applications. A task is a function which defines what happens when a worker receives a message.

Each task needs to return an error as a last return value. In addition to error tasks can now return any number of arguments.

Examples of valid tasks:

```go
func Add(args ...int64) (int64, error) {
  sum := int64(0)
  for _, arg := range args {
    sum += arg
  }
  return sum, nil
}

func Multiply(args ...int64) (int64, error) {
  sum := int64(1)
  for _, arg := range args {
    sum *= arg
  }
  return sum, nil
}

// You can use context.Context as first argument to tasks, for example to create spans, see Tracing
func TaskWithContext(ctx context.Context, arg string) error {
  // ... use ctx ...
  return nil
}

// Tasks need to return at least error as a minimal requirement
func DummyTask(arg string) error {
  return errors.New(arg)
}

// You can also return multiple results from the task
func DummyTask2(arg1, arg2 string) (string, string, error) {
  return arg1, arg2, nil
}
```

#### Registering Tasks

Before your workers can consume a task, you need to register it with the server. This is done by assigning a task a unique name:

```go
server.RegisterTasks(map[string]any{
  "add":      Add,
  "multiply": Multiply,
})
```

Tasks can also be registered one by one:

```go
server.RegisterTask("add", Add)
server.RegisterTask("multiply", Multiply)
```

Simply put, when a worker receives a message like this:

```json
{
  "UUID": "48760a1a-8576-4536-973b-da09048c2ac5",
  "Name": "add",
  "RoutingKey": "",
  "ETA": null,
  "GroupUUID": "",
  "GroupTaskCount": 0,
  "Args": [
    {
      "Type": "int64",
      "Value": 1
    },
    {
      "Type": "int64",
      "Value": 1
    }
  ],
  "Immutable": false,
  "RetryCount": 0,
  "RetryTimeout": 0,
  "OnSuccess": null,
  "OnError": null,
  "ChordCallback": null
}
```

It will call Add(1, 1). Each task should return an error as well so we can handle failures.

Ideally, tasks should be idempotent which means there will be no unintended consequences when a task is called multiple times with the same arguments.

#### Signatures

A signature wraps calling arguments, execution options (such as immutability) and success/error callbacks of a task so it can be sent across the wire to workers. Task signatures implement a simple interface:

```go
// Arg represents a single argument passed to invocation of a task
type Arg struct {
  Name  string
  Type  string
  Value any
}

// Headers represents the headers which should be used to direct the task
type Headers map[string]any

// Signature represents a single task invocation
type Signature struct {
  UUID           string
  Name           string
  RoutingKey     string
  ETA            *time.Time
  GroupUUID      string
  GroupTaskCount int
  Args           []Arg
  Headers        Headers
  Priority       uint8
  Immutable      bool
  RetryCount     int
  RetryTimeout   int
  OnSuccess      []*Signature
  OnError        []*Signature
  ChordCallback  *Signature

  BrokerMessageGroupId        string
  SQSReceiptHandle            string
  StopTaskDeletionOnError     bool
  IgnoreWhenTaskNotRegistered bool
  Recoveries                  int
}
```

`UUID` is a unique ID of a task. You can either set it yourself or it will be automatically generated.

`Name` is the unique task name by which it is registered against a Server instance.

`RoutingKey` is used for routing a task to correct queue. If you leave it empty, the default behaviour will be to set it to the default queue's binding key for direct exchange type and to the default queue name for other exchange types.

`ETA` is  a timestamp used for delaying a task. if it's nil, the task will be published for workers to consume immediately. If it is set, the task will be delayed until the ETA timestamp.

`GroupUUID`, `GroupTaskCount` are useful for creating groups of tasks.

`Args` is a list of arguments that will be passed to the task when it is executed by a worker.

`Headers` is a list of headers that will be used when publishing the task to AMQP queue.

`Priority` is the priority of the message, only used by AMQP.

`Immutable` is a flag which defines whether a result of the executed task can be modified or not. This is important with `OnSuccess` callbacks. Immutable task will not pass its result to its success callbacks while a mutable task will append its result to args sent to callback tasks. Long story short, set Immutable to false if you want to pass result of the first task in a chain to the second task.

`RetryCount` specifies how many times a failed task should be retried (defaults to 0). Retry attempts will be spaced out in time, after each failure another attempt will be scheduled further to the future.

`RetryTimeout` specifies how long to wait before resending task to the queue for retry attempt. Default behaviour is to use fibonacci sequence to increase the timeout after each failed retry attempt, up to a year.

`OnSuccess` defines tasks which will be called after the task has executed successfully. It is a slice of task signature structs.

`OnError` defines tasks which will be called after the task execution fails. The first argument passed to error callbacks will be the error string returned from the failed task.

`ChordCallback` is used to create a callback to a group of tasks.

`BrokerMessageGroupId` is the message group ID, required when using SQS FIFO queues.

`SQSReceiptHandle` is set by the SQS broker when it receives a task.

`StopTaskDeletionOnError` keeps the message of a failed task in SQS, so that it can be moved to a dead-letter queue.

`IgnoreWhenTaskNotRegistered` discards the task if the worker receiving it has not registered it, instead of returning it to the queue.

`Recoveries` is how often the task was delivered again because its worker has crashed. It is set by workers, see [Crashed Workers](#crashed-workers).

#### Supported Types

Machinery encodes tasks to JSON before sending them to the broker. Task results are also stored in the backend as JSON encoded strings. Therefore only types with native JSON representation can be supported. Currently supported types are:

* `bool`
* `int`
* `int8`
* `int16`
* `int32`
* `int64`
* `uint`
* `uint8`
* `uint16`
* `uint32`
* `uint64`
* `float32`
* `float64`
* `string`
* `[]bool`
* `[]int`
* `[]int8`
* `[]int16`
* `[]int32`
* `[]int64`
* `[]uint`
* `[]uint8`
* `[]byte`
* `[]uint16`
* `[]uint32`
* `[]uint64`
* `[]float32`
* `[]float64`
* `[]string`

#### Sending Tasks

Tasks can be called by passing an instance of `Signature` to an `Server` instance. E.g:

```go
import (
  "github.com/RichardKnop/machinery/v2/tasks"
)

signature := &tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 1,
    },
    {
      Type:  "int64",
      Value: 1,
    },
  },
}

asyncResult, err := server.SendTask(signature)
if err != nil {
  // failed to send the task
  // do something with the error
}
```

#### Delayed Tasks

You can delay a task by setting the `ETA` timestamp field on the task signature.

```go
// Delay the task by 5 seconds
eta := time.Now().UTC().Add(time.Second * 5)
signature.ETA = &eta
```

With Google Cloud Pub/Sub, workers receive delayed tasks straight away and hold them until their `ETA`:

* A task is lost if its delay is longer than the message retention of the subscription, which is 7 days by default.
* A worker holds a message for at most half of `MaxExtension`, 30 minutes by default, and then returns it to be delivered again. If the subscription has a dead-letter topic, this counts as a delivery attempt.
* A worker holds up to 1,000 messages, including delayed tasks.

#### Retry Tasks

You can set a number of retry attempts before declaring task as failed. Fibonacci sequence will be used to space out retry requests over time. (See `RetryTimeout` for details.)

```go
// If the task fails, retry it up to 3 times
signature.RetryCount = 3
```

Alternatively, you can return `tasks.ErrRetryTaskLater` from your task and specify duration after which the task should be retried, e.g.:

```go
return tasks.NewErrRetryTaskLater("some error", 4*time.Hour)
```

Your own error types can do the same by implementing `tasks.Retriable`. They can also be wrapped:

```go
func (e *RateLimitError) RetryIn() time.Duration {
  return e.wait
}
```

If `RetryCount` is set, it limits these retries too. Otherwise the task is retried each time it returns this error.

#### Cancel Tasks

Set `TaskCancellation` in the configuration of all workers, and of applications cancelling tasks:

```go
cnf := &config.Config{
  TaskCancellation: true,
  // ...
}
```

You can then cancel a task using its UUID, or all tasks of a workflow:

```go
err := server.CancelTask(signature.UUID)
err := server.CancelGroup(group)
err := server.CancelChain(chain)
err := server.CancelChord(chord)
```

Workers do not run a cancelled task, including delayed tasks and retries. Its state changes to `REVOKED`, and getting its result returns `tasks.ErrCancelled`. No success or error callbacks are sent, and neither are the next tasks of a chain, or the callback of a chord.

* Tasks which have started or finished already are not stopped.
* A task stays in its queue until a worker receives it.
* The Redis and eager result backends are supported. For others, `ErrCancellationNotSupported` is returned.
* Workers read from the result backend once more for each task.
* Older versions do not know the state `REVOKED`. If they wait for the result of a cancelled task, they do so forever, or until their timeout. Before cancelling tasks, upgrade all applications reading results.
* A cancellation is kept for 7 days. If you delay tasks for longer, increase `CancellationsExpireIn`, which is in seconds. Otherwise they run after all.
* If you set the `UUID` of tasks yourself, do not use the UUID of a cancelled task again during this time.

#### Get Pending Tasks

Tasks currently waiting in the queue to be consumed by workers can be inspected, e.g.:

```go
pendingTasks, err := server.GetBroker().GetPendingTasks("some_queue")
```

> Currently only supported by Redis and AMQP brokers.

#### Keeping Results

If you configure a result backend, the task states and results will be persisted. Possible states:

```go
const (
	// StatePending - initial state of a task
	StatePending = "PENDING"
	// StateReceived - when task is received by a worker
	StateReceived = "RECEIVED"
	// StateStarted - when the worker starts processing the task
	StateStarted = "STARTED"
	// StateRetry - when failed task has been scheduled for retry
	StateRetry = "RETRY"
	// StateSuccess - when the task is processed successfully
	StateSuccess = "SUCCESS"
	// StateFailure - when processing of the task fails
	StateFailure = "FAILURE"
	// StateRevoked - when the task was cancelled before it has finished
	StateRevoked = "REVOKED"
)
```

> When using AMQP as a result backend, task states will be persisted in separate queues for each task. The queue is deleted once the final state has been read, or when results expire. Although RabbitMQ can scale up to thousands of queues, it is strongly advised to use a better suited result backend (e.g. Memcache) when you are expecting to run a large number of parallel tasks.

```go
// TaskResult represents an actual return value of a processed task
type TaskResult struct {
  Type  string `bson:"type"`
  Value any    `bson:"value"`
}

// TaskState represents a state of a task
type TaskState struct {
  TaskUUID  string        `bson:"_id"`
  TaskName  string        `bson:"task_name"`
  State     string        `bson:"state"`
  Results   []*TaskResult `bson:"results"`
  Error     string        `bson:"error"`
  CreatedAt time.Time     `bson:"created_at"`
  TTL       int64         `bson:"ttl,omitempty"`
}

// GroupMeta stores useful metadata about tasks within the same group
// E.g. UUIDs of all tasks which are used in order to check if all tasks
// completed successfully or not and thus whether to trigger chord callback
type GroupMeta struct {
  GroupUUID      string    `bson:"_id"`
  TaskUUIDs      []string  `bson:"task_uuids"`
  ChordTriggered bool      `bson:"chord_triggered"`
  Lock           bool      `bson:"lock"`
  CreatedAt      time.Time `bson:"created_at"`
  TTL            int64     `bson:"ttl,omitempty"`
}
```

`TaskResult` represents one of the return values of a processed task.

`TaskState` struct will be serialized and stored every time a task state changes.

`GroupMeta` stores useful metadata about tasks within the same group. E.g. UUIDs of all tasks which are used in order to check if all tasks completed successfully or not and thus whether to trigger chord callback.

`AsyncResult` object allows you to check for the state of a task:

```go
taskState := asyncResult.GetState()
fmt.Printf("Current state of %v task is:\n", taskState.TaskUUID)
fmt.Println(taskState.State)
```

There are couple of convenient methods to inspect the task status:

```go
asyncResult.GetState().IsCompleted()
asyncResult.GetState().IsSuccess()
asyncResult.GetState().IsFailure()
asyncResult.GetState().IsRevoked()
```

You can also do a synchronous blocking call to wait for a task result:

```go
results, err := asyncResult.Get(5 * time.Millisecond)
if err != nil {
  // getting result of a task failed
  // do something with the error
}
for _, result := range results {
  fmt.Println(result.Interface())
}
```

#### Error Handling

When a task returns with an error, the default behavior is to first attempt to retry the task if it's retriable, otherwise log the error and then eventually call any error callbacks.

To customize this, you can set a custom error handler on the worker which can do more than just logging after retries fail and error callbacks are triggered:

```go
worker.SetErrorHandler(func(err error) {
  customHandler(err)
})
```

The error handler is also called each time the worker fails to receive tasks, for example because the broker is not available. The worker keeps trying to connect, waiting up to a minute between attempts. To give up instead, call `worker.Quit()` in the error handler, which makes `worker.Launch()` return.

### Workflows

Running a single asynchronous task is fine but often you will want to design a workflow of tasks to be executed in an orchestrated way. There are couple of useful functions to help you design workflows.

#### Groups

`Group` is a set of tasks which will be executed in parallel, independent of each other. E.g.:

```go
import (
  "github.com/RichardKnop/machinery/v2/tasks"
)

signature1 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 1,
    },
    {
      Type:  "int64",
      Value: 1,
    },
  },
}

signature2 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 5,
    },
    {
      Type:  "int64",
      Value: 5,
    },
  },
}

group, _ := tasks.NewGroup(&signature1, &signature2)
asyncResults, err := server.SendGroup(group, 0) //The second parameter specifies the number of concurrent sending tasks. 0 means unlimited.
if err != nil {
  // failed to send the group
  // do something with the error
}
```

`SendGroup` returns a slice of `AsyncResult` objects. So you can do a blocking call and wait for the result of groups tasks:

```go
for _, asyncResult := range asyncResults {
  results, err := asyncResult.Get(5 * time.Millisecond)
  if err != nil {
    // getting result of a task failed
    // do something with the error
  }
  for _, result := range results {
    fmt.Println(result.Interface())
  }
}
```

#### Chords

`Chord` allows you to define a callback to be executed after all tasks in a group finished processing, e.g.:

```go
import (
  "github.com/RichardKnop/machinery/v2/tasks"
)

signature1 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 1,
    },
    {
      Type:  "int64",
      Value: 1,
    },
  },
}

signature2 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 5,
    },
    {
      Type:  "int64",
      Value: 5,
    },
  },
}

signature3 := tasks.Signature{
  Name: "multiply",
}

group, _ := tasks.NewGroup(&signature1, &signature2)
chord, _ := tasks.NewChord(group, &signature3)
chordAsyncResult, err := server.SendChord(chord, 0) //The second parameter specifies the number of concurrent sending tasks. 0 means unlimited.
if err != nil {
  // failed to send the chord
  // do something with the error
}
```

The above example executes task1 and task2 in parallel, aggregates their results and passes them to task3. Therefore what would end up happening is:

```
multiply(add(1, 1), add(5, 5))
```

More explicitly:

```
(1 + 1) * (5 + 5) = 2 * 10 = 20
```

`SendChord` returns `ChordAsyncResult` which follows AsyncResult's interface. So you can do a blocking call and wait for the result of the callback:

```go
results, err := chordAsyncResult.Get(5 * time.Millisecond)
if err != nil {
  // getting result of a chord failed
  // do something with the error
}
for _, result := range results {
  fmt.Println(result.Interface())
}
```

#### Chains

`Chain` is simply a set of tasks which will be executed one by one, each successful task triggering the next task in the chain. E.g.:

```go
import (
  "github.com/RichardKnop/machinery/v2/tasks"
)

signature1 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 1,
    },
    {
      Type:  "int64",
      Value: 1,
    },
  },
}

signature2 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 5,
    },
    {
      Type:  "int64",
      Value: 5,
    },
  },
}

signature3 := tasks.Signature{
  Name: "multiply",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 4,
    },
  },
}

chain, _ := tasks.NewChain(&signature1, &signature2, &signature3)
chainAsyncResult, err := server.SendChain(chain)
if err != nil {
  // failed to send the chain
  // do something with the error
}
```

The above example executes task1, then task2 and then task3. When a task is completed successfully, the result is appended to the end of list of arguments for the next task in the chain. Therefore what would end up happening is:

```
multiply(4, add(5, 5, add(1, 1)))
```

More explicitly:

```
  4 * (5 + 5 + (1 + 1))   # task1: add(1, 1)        returns 2
= 4 * (5 + 5 + 2)         # task2: add(5, 5, 2)     returns 12
= 4 * (12)                # task3: multiply(4, 12)  returns 48
= 48
```

`SendChain` returns `ChainAsyncResult` which follows AsyncResult's interface. So you can do a blocking call and wait for the result of the whole chain:

```go
results, err := chainAsyncResult.Get(5 * time.Millisecond)
if err != nil {
  // getting result of a chain failed
  // do something with the error
}
for _, result := range results {
  fmt.Println(result.Interface())
}
```

### Periodic Tasks & Workflows

Machinery now supports scheduling periodic tasks and workflows. See examples below.

Schedules use the standard [cron format](https://pkg.go.dev/github.com/robfig/cron/v3#hdr-CRON_Expression_Format), with minutes as the first field. You can add a field for seconds before it, for example `*/10 * * * * *` runs every 10 seconds.

If several servers register the same periodic task, their clocks have to be synchronised, and differ by much less than the time between two runs.

#### Periodic Tasks

```go
import (
  "github.com/RichardKnop/machinery/v2/tasks"
)

signature := &tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 1,
    },
    {
      Type:  "int64",
      Value: 1,
    },
  },
}
err := server.RegisterPeriodicTask("0 6 * * *", "periodic-task", signature)
if err != nil {
  // failed to register periodic task
}
```

#### Periodic Groups

```go
import (
  "github.com/RichardKnop/machinery/v2/tasks"
)

signature1 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 1,
    },
    {
      Type:  "int64",
      Value: 1,
    },
  },
}

signature2 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 5,
    },
    {
      Type:  "int64",
      Value: 5,
    },
  },
}

// The third parameter specifies the number of concurrent sending tasks. 0 means unlimited.
err := server.RegisterPeriodicGroup("0 6 * * *", "periodic-group", 0, &signature1, &signature2)
if err != nil {
  // failed to register periodic group
}
```

#### Periodic Chains

```go
import (
  "github.com/RichardKnop/machinery/v2/tasks"
)

signature1 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 1,
    },
    {
      Type:  "int64",
      Value: 1,
    },
  },
}

signature2 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 5,
    },
    {
      Type:  "int64",
      Value: 5,
    },
  },
}

signature3 := tasks.Signature{
  Name: "multiply",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 4,
    },
  },
}

err := server.RegisterPeriodicChain("0 6 * * *", "periodic-chain", &signature1, &signature2, &signature3)
if err != nil {
  // failed to register periodic chain
}
```

#### Periodic Chords

```go
import (
  "github.com/RichardKnop/machinery/v2/tasks"
)

signature1 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 1,
    },
    {
      Type:  "int64",
      Value: 1,
    },
  },
}

signature2 := tasks.Signature{
  Name: "add",
  Args: []tasks.Arg{
    {
      Type:  "int64",
      Value: 5,
    },
    {
      Type:  "int64",
      Value: 5,
    },
  },
}

signature3 := tasks.Signature{
  Name: "multiply",
}

// The fourth parameter is the callback, followed by tasks of the group
err := server.RegisterPeriodicChord("0 6 * * *", "periodic-chord", 0, &signature3, &signature1, &signature2)
if err != nil {
  // failed to register periodic chord
}
```

### Upgrading

#### From v2.5

* AMQP and Redis workers return a task to its queue if its state cannot be saved before running it, or if it cannot be sent again to retry it. Before, the task was lost. See [Unavailable Result Backend](#unavailable-result-backend).
* The handler set by `SetPreTaskHandler` of a server is now also called for tasks of groups and chords. Before, it was only called for single tasks, the first task of chains, and callbacks.
* `SendGroup` and `SendChord` do not send any tasks if saving their state `PENDING` fails.

#### From v2.4.0

Read the section above too.

* Traces use OpenTelemetry instead of OpenTracing, which is archived. If you use tracing, set the tracer provider and propagator of OpenTelemetry, see [Tracing](#tracing). A global tracer of OpenTracing is not used any more. If your own code still uses OpenTracing, the [bridge](https://pkg.go.dev/go.opentelemetry.io/otel/bridge/opentracing) of OpenTelemetry connects both.
* Upgrade applications sending and running tasks together to keep their traces connected. Tasks themselves are compatible.

#### From v2.3.0

Read the sections above too.

* If you restrict Redis commands using ACLs, allow workers to use `EVAL` and `EVALSHA`. They are needed for delayed tasks and retries.

#### From v2.2.0

Read the sections above too.

* With Pub/Sub, upgrade workers before applications sending delayed tasks. Older workers ignore the `ETA` and would run them straight away. See [Delayed Tasks](#delayed-tasks) for limits.
* Pub/Sub workers now respect their concurrency. Increase it if they relied on running more tasks.
* The error handler of Redis workers is called when Redis is not available, which can cause new alerts.
* Redis workers only receive a task once they can run it, so more tasks stay in the queue while they are busy. `SetPreConsumeHandler` now also works with the go-redis broker.

#### From v2.1.0

Read the sections above too.

* If you create the MongoDB or Pub/Sub client yourself, change the import to `go.mongodb.org/mongo-driver/v2` or `cloud.google.com/go/pubsub/v2`.
* MongoDB 4.4 or newer is required.
* Logs are written using `log/slog`, and the text of most messages is different. See [Custom Logger](#custom-logger).
* The Redis lock now uses `TLSConfig`, so its server has to support TLS if it is set. A password containing `:` has to be written as `:pass:word@host`, as for the broker and backend.
* Sending chords with the null backend returns `ErrChordsNotSupported`.

#### From v2.0.16 or older

Read the sections above too.

* Go 1.26 or newer is required, as security fixes of dependencies need it.
* The AMQP result backend now uses durable queues, as recent versions of RabbitMQ reject transient ones by default. RabbitMQ does not allow the same queue to be declared both ways, so applications sharing results have to be upgraded together, ideally once all pending tasks have finished. This includes applications still using v1.
* With a `direct` exchange and a `BindingKey` different from `DefaultQueue`, older versions also copied each task to a queue named after the `BindingKey`. It is no longer used. If you do not consume it yourself, delete it after upgrading all publishers.

### Development

You need Go, and [Docker](https://www.docker.com/) for integration tests. To try the examples, start the services they use:

```sh
docker run -d -p 5672:5672 rabbitmq
docker run -d -p 6379:6379 redis
```

#### Testing

Unit tests have no external dependencies:

```sh
make test
```

Integration tests only require [Docker](https://www.docker.com/) to be running:

```sh
make integration-test
```

All required services (RabbitMQ, Redis, Memcached, MongoDB, DynamoDB local, an SQS compatible server and a Google Cloud Pub/Sub emulator) are started automatically in containers using [testcontainers-go](https://github.com/testcontainers/testcontainers-go), and removed when tests finish. The first run takes longer as it needs to download the images.

Integration tests live in a separate Go module in the `integration-tests` directory, so their dependencies are not added to projects using machinery. To run a single test:

```sh
cd integration-tests
go test . -run TestAmqpAmqp -v
```

#### Linting

Code is checked using [golangci-lint](https://golangci-lint.run/), which also formats it:

```sh
make lint
make fmt
```

### License

Machinery is available under the [Mozilla Public License 2.0](LICENSE). In short:

* You can use it in commercial and closed source applications. Your own code does not have to be published, or use the same license.
* If you distribute an application containing Machinery, tell its users where to get the source code of Machinery. A link to this repository is enough if you have not changed it.
* If you change files of Machinery and distribute the result, those files have to be available under the same license.

This summary is not legal advice, only the license itself applies. Mozilla answers common questions in its [FAQ](https://www.mozilla.org/en-US/MPL/2.0/FAQ/).
