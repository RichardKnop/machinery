package machinery_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	eagerbroker "github.com/RichardKnop/machinery/v2/brokers/eager"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
	lockiface "github.com/RichardKnop/machinery/v2/locks/iface"
)

const everySecond = "@every 1s"

// lockedLock is a lock which is always held by another server
type lockedLock struct {
	tried chan string
}

func (l lockedLock) Lock(key string, _ int64) error {
	l.tried <- key
	return errors.New("locked")
}

func (l lockedLock) LockWithRetries(key string, value int64) error { return l.Lock(key, value) }

// newRecordingServer returns a server which runs tasks straight away. The task "record" sends its
// argument to the channel, and returns it.
func newRecordingServer(t *testing.T, lock lockiface.Lock) (*machinery.Server, chan string) {
	t.Helper()

	broker := eagerbroker.New()
	server := machinery.NewServer(&config.Config{}, broker, eagerbackend.New(), lock)
	broker.(eagerbroker.Mode).AssignWorker(server.NewWorker("worker", 1))

	recorded := make(chan string, 100)
	require.NoError(t, server.RegisterTask("record", func(args ...string) (string, error) {
		value := ""
		for _, arg := range args {
			value += arg
		}
		recorded <- value
		return value, nil
	}))
	return server, recorded
}

func record(arg string) *tasks.Signature {
	return &tasks.Signature{Name: "record", Args: []tasks.Arg{{Type: "string", Value: arg}}}
}

func receive(t *testing.T, recorded <-chan string) string {
	t.Helper()

	select {
	case value := <-recorded:
		return value
	case <-time.After(10 * time.Second):
		t.Fatal("The task was not run")
		return ""
	}
}

func TestPeriodicTasks(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		register func(*machinery.Server, string) error
		expected []string // recorded by each run
	}{
		"task": {
			func(s *machinery.Server, spec string) error { return s.RegisterPeriodicTask(spec, "name", record("a")) },
			[]string{"a"},
		},
		"chain": {
			func(s *machinery.Server, spec string) error {
				return s.RegisterPeriodicChain(spec, "name", record("a"), record("b"))
			},
			[]string{"a", "ba"},
		},
		"group": {
			func(s *machinery.Server, spec string) error {
				return s.RegisterPeriodicGroup(spec, "name", 0, record("a"), record("b"))
			},
			[]string{"a", "b"},
		},
		"chord": {
			func(s *machinery.Server, spec string) error {
				return s.RegisterPeriodicChord(spec, "name", 0, record("c"), record("a"), record("a"))
			},
			[]string{"a", "a", "caa"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			t.Run("runs repeatedly", func(t *testing.T) {
				t.Parallel()

				server, recorded := newRecordingServer(t, eagerlock.New())
				require.NoError(t, tc.register(server, everySecond))

				// The second run must not be affected by arguments added in the first one
				for range 2 {
					var values []string
					for range tc.expected {
						values = append(values, receive(t, recorded))
					}
					assert.ElementsMatch(t, tc.expected, values)
				}
			})

			t.Run("does not run without the lock", func(t *testing.T) {
				t.Parallel()

				lock := lockedLock{tried: make(chan string, 100)}
				server, recorded := newRecordingServer(t, lock)
				require.NoError(t, tc.register(server, everySecond))

				// The first run is finished when the second one starts
				first, second := receive(t, lock.tried), receive(t, lock.tried)
				assert.Contains(t, first, "name"+everySecond)
				assert.Equal(t, first, second)
				assert.Empty(t, recorded)
			})

			t.Run("invalid schedule", func(t *testing.T) {
				t.Parallel()

				server, _ := newRecordingServer(t, eagerlock.New())
				assert.Error(t, tc.register(server, "invalid"))
			})
		})
	}
}

func TestSendChainWithContext(t *testing.T) {
	t.Parallel()

	server, recorded := newRecordingServer(t, eagerlock.New())
	chain, err := tasks.NewChain(record("a"), record("b"))
	require.NoError(t, err)

	result, err := server.SendChainWithContext(context.Background(), chain)
	require.NoError(t, err)
	values, err := result.GetWithTimeout(10*time.Second, time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, "ba", values[0].Interface())
	assert.Equal(t, "a", receive(t, recorded))
	assert.Equal(t, "ba", receive(t, recorded))
}

func TestPeriodicTaskSchedules(t *testing.T) {
	t.Parallel()

	for spec, valid := range map[string]bool{
		"* * * * *":                  true,
		"*/10 * * * * *":             true,
		"TZ=Europe/London 0 6 * * *": true,
		"@hourly":                    true,
		"* * * *":                    false,
		"60 * * * * *":               false,
		"* * * * * * *":              false,
	} {
		server, _ := newRecordingServer(t, eagerlock.New())
		err := server.RegisterPeriodicTask(spec, "name", record("a"))
		assert.Equal(t, valid, err == nil, "%s: %v", spec, err)
	}
}

func TestPeriodicTaskWithSeconds(t *testing.T) {
	t.Parallel()

	server, recorded := newRecordingServer(t, eagerlock.New())
	require.NoError(t, server.RegisterPeriodicTask("* * * * * *", "name", record("a")))
	receive(t, recorded)
	start := time.Now()
	receive(t, recorded)
	receive(t, recorded)
	assert.InDelta(t, 2, time.Since(start).Seconds(), 0.5)
}
