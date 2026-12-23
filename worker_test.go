package machinery_test

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/brokers/errs"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	eagerbroker "github.com/RichardKnop/machinery/v2/brokers/eager"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func TestRedactURL(t *testing.T) {
	t.Parallel()

	for url, expected := range map[string]string{
		"":                                            "",
		"amqp://guest:secret@localhost:5672":          "amqp://localhost:5672",
		"redis://user:secret@localhost:6379/0":        "redis://localhost:6379",
		"redis://:sec/ret@localhost:6379":             "redis://localhost:6379",
		"redis://:12/ret@localhost:6379":              "redis://localhost:6379",
		"mongodb://u:secret@h1:1,h2:2/db?a=b":         "mongodb://h1:1,h2:2",
		"https://sqs.example.com/123":                 "https://sqs.example.com",
		"localhost:6379":                              "localhost:6379",
		"127.0.0.1:6379":                              "127.0.0.1:6379",
		"secret@127.0.0.1:6379":                       "127.0.0.1:6379",
		"user:secret@localhost:6379":                  "localhost:6379",
		"user:sec@ret@localhost:6379":                 "localhost:6379",
		"amqp://u:secret@h1:1;amqp://u:secret@h2:2":   "amqp://h2:2",
		"amqp://u:secret@h1:1/;amqp://u:secret@h2:2/": "amqp://h2:2",
	} {
		assert.Equal(t, expected, machinery.RedactURL(url), url)
	}
}

func TestPreConsumeHandler(t *testing.T) {
	t.Parallel()

	worker := &machinery.Worker{}

	worker.SetPreConsumeHandler(SamplePreConsumeHandler)
	assert.True(t, worker.PreConsumeHandler())
}

func SamplePreConsumeHandler(w *machinery.Worker) bool {
	return true
}

func TestRetryCount(t *testing.T) {
	t.Parallel()

	later := tasks.NewErrRetryTaskLater("failed", time.Millisecond)
	other := errors.New("failed")

	for name, tc := range map[string]struct {
		retryCount   int
		errs         []error // returned by each run, the last one is repeated
		expectedRuns int
		expected     string
	}{
		"no retries":                    {0, []error{other}, 1, tasks.StateFailure},
		"limit":                         {3, []error{other}, 4, tasks.StateFailure},
		"retry later, limit":            {3, []error{later}, 4, tasks.StateFailure},
		"retry later, limit of 1":       {1, []error{later}, 2, tasks.StateFailure},
		"retry later, without a limit":  {0, []error{later, later, later, later, later, nil}, 6, tasks.StateSuccess},
		"retry later after other error": {1, []error{other, later}, 2, tasks.StateFailure},
		"other error after retry later": {2, []error{later, other}, 3, tasks.StateFailure},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// The eager broker runs retries straight away
			broker := eagerbroker.New()
			server := machinery.NewServer(&config.Config{}, broker, eagerbackend.New(), eagerlock.New())
			broker.(eagerbroker.Mode).AssignWorker(server.NewWorker("worker", 1))

			runs := 0
			require.NoError(t, server.RegisterTask("task", func() error {
				err := tc.errs[min(runs, len(tc.errs)-1)]
				runs++
				if runs > 20 {
					return nil // stop retrying forever
				}
				return err
			}))

			signature := &tasks.Signature{UUID: "task", Name: "task", RetryCount: tc.retryCount}
			_, err := server.SendTask(signature)
			require.NoError(t, err)

			assert.Equal(t, tc.expectedRuns, runs)
			state, err := server.GetBackend().GetState("task")
			require.NoError(t, err)
			assert.Equal(t, tc.expected, state.State)
		})
	}
}

func TestTaskHandlers(t *testing.T) {
	t.Parallel()

	for name, taskErr := range map[string]error{"success": nil, "failure": errors.New("failed")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			broker := eagerbroker.New()
			server := machinery.NewServer(&config.Config{}, broker, eagerbackend.New(), eagerlock.New())
			worker := server.NewWorker("worker", 1)
			broker.(eagerbroker.Mode).AssignWorker(worker)

			var calls []string
			worker.SetPreTaskHandler(func(s *tasks.Signature) { calls = append(calls, "pre "+s.UUID) })
			worker.SetPostTaskHandler(func(s *tasks.Signature) { calls = append(calls, "post "+s.UUID) })
			worker.SetErrorHandler(func(err error) { calls = append(calls, "error "+err.Error()) })
			require.NoError(t, server.RegisterTask("task", func() error {
				calls = append(calls, "task")
				return taskErr
			}))

			_, err := server.SendTask(&tasks.Signature{UUID: "uuid", Name: "task"})
			require.NoError(t, err)

			expected := []string{"pre uuid", "task", "post uuid"}
			if taskErr != nil {
				expected = []string{"pre uuid", "task", "error failed", "post uuid"}
			}
			assert.Equal(t, expected, calls)
		})
	}
}

func TestErrorCallbacks(t *testing.T) {
	t.Parallel()

	server, recorded := newRecordingServer(t, eagerlock.New())
	require.NoError(t, server.RegisterTask("fail", func() error { return errors.New("failed") }))

	_, err := server.SendTask(&tasks.Signature{
		Name:      "fail",
		OnSuccess: []*tasks.Signature{record("success")},
		OnError:   []*tasks.Signature{{Name: "unknown"}, record(" first"), record(" second")},
	})
	require.NoError(t, err)

	assert.Equal(t, "failed first", receive(t, recorded))
	assert.Equal(t, "failed second", receive(t, recorded))
	assert.Empty(t, recorded)
}

func TestStopTaskDeletionOnError(t *testing.T) {
	t.Parallel()

	server, _ := newRecordingServer(t, eagerlock.New())
	require.NoError(t, server.RegisterTask("fail", func() error { return errors.New("failed") }))
	worker := server.NewWorker("worker", 1)

	assert.NoError(t, worker.Process(&tasks.Signature{Name: "fail"}))
	assert.Equal(t, errs.ErrStopTaskDeletion, worker.Process(&tasks.Signature{Name: "fail", StopTaskDeletionOnError: true}))
	assert.NoError(t, worker.Process(&tasks.Signature{Name: "record", StopTaskDeletionOnError: true}))
}

func TestStopTaskDeletionOnErrorWithEagerBroker(t *testing.T) {
	t.Parallel()

	server, _ := newRecordingServer(t, eagerlock.New())
	require.NoError(t, server.RegisterTask("fail", func() error { return errors.New("failed") }))

	_, err := server.SendTask(&tasks.Signature{Name: "fail", StopTaskDeletionOnError: true})
	assert.NoError(t, err)
}
