# Machinery

A Go library for running tasks asynchronously in workers, using a message broker. This file is for changing Machinery itself. [README.md](README.md) explains how to use it.

## Commands

| Command | Purpose |
|---|---|
| `make test` | Unit tests, without external services |
| `make integration-test` | Integration tests. They need Docker, and start all services in containers. |
| `make lint` | golangci-lint in both modules |
| `make fmt` | Formats both modules |
| `go test -race -run TestName ./brokers/redis` | One unit test |
| `cd integration-tests && go test -race -count=1 -run TestName .` | One integration test |

There are two Go modules: the root, and `integration-tests`, which keeps test dependencies away from users. Commands such as `go vet ./...` and `go mod tidy` only cover one of them. Run `go mod tidy` in both after changing dependencies.

## Architecture

1. `Server` (`server.go`) sends tasks. It saves the state `PENDING` in the result backend, and publishes a `tasks.Signature` as JSON to the broker.
2. The broker delivers the message to a `Worker` (`worker.go`), which calls the registered function using reflection (`tasks/`).
3. The worker saves the state and results in the backend, and sends retries, callbacks, the next task of a chain, or the callback of a chord.

| Path | Contents |
|---|---|
| `brokers/` | AMQP, Redis, SQS, Google Cloud Pub/Sub and eager, implementing `brokers/iface` |
| `backends/` | Result backends, implementing `backends/iface`, and `backends/result` for reading results |
| `locks/` | Make sure that only one server sends a periodic task |
| `common/` | Code shared by brokers and backends |
| `tasks/` | Signatures, workflows, states and calling functions |
| `internal/` | Packages which users cannot import |
| `integration-tests/internal/testenv/` | Containers for integration tests |

- The Redis broker and backend have two implementations each: `redis.go` uses redigo, and `goredis.go` uses go-redis. Most changes are needed in both.
- The eager broker runs tasks straight away in the same process. Use it with the eager backend in unit tests.
- Messages can come from older versions, so new fields of a signature must be optional.

## Compatibility

- Do not break the exported API of v2: no removed or renamed identifiers, changed signatures, or new methods in exported interfaces. Add an optional interface instead, such as `DelayedTaskScanner`.
- Keep the text of existing errors, as applications may depend on it.
- Deprecate instead of removing, using a `Deprecated:` comment.
- The `go` directive is the oldest version of Go which is still supported. Do not raise it without a reason.
- If users have to do something when upgrading, add it to "Upgrading" in the README.

## Code style

The linter enforces formatting and common mistakes. Follow the surrounding code, and the [Uber Go Style Guide](https://github.com/uber-go/guide/blob/master/style.md) if in doubt. Do not rewrite unrelated code to match it.

- Wrap errors using `%w`, and compare them using `errors.Is` or `errors.As`.
- Log using the `log` package of this repository, with a constant message and attributes: `log.Error("Failed to publish a task", "task_uuid", signature.UUID, "error", err)`. Never log credentials, use `RedactURL` for addresses.
- Every goroutine needs a way to stop, and `StopConsuming` has to wait for it.
- Comments explain why, not what. Exported identifiers have a comment.
- Prefer the standard library to new dependencies.

## Tests

- For a bug fix, first write a test which fails without the fix.
- Test behaviour which needs a real broker or backend in `integration-tests`, and everything else next to the code.
- Use `t.Parallel()` unless the test changes global state, and `testify` for assertions.
- Give queues and keys unique names using `uuid.NewString()`, as tests share the containers. The current time is not unique.
- Wait for a condition or channel with a timeout instead of sleeping. Run tests of concurrent code repeatedly using `-count`.

## Pull requests

- Keep them small, with one topic each. Branch from `master`.
- `make lint`, `make test` and `make integration-test` have to pass.
- The title says what changes, for example "Do not log passwords in addresses without a scheme". The description explains why, what users notice, and which issue it fixes (`Fixes #123`).
- Update the README if behaviour or settings change.
