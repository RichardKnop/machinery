package machinery_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	backendsiface "github.com/RichardKnop/machinery/v2/backends/iface"
	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// groupBroker fails to publish tasks called "unavailable". The others are only published after
// that, if there is one.
type groupBroker struct {
	brokersiface.Broker
	failed chan struct{}

	mu          sync.Mutex
	routingKeys []string
}

func (b *groupBroker) Publish(_ context.Context, signature *tasks.Signature) error {
	if signature.Name == "unavailable" {
		close(b.failed)
		return errUnavailable
	}
	if b.failed != nil {
		<-b.failed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.routingKeys = append(b.routingKeys, signature.RoutingKey)
	return nil
}

func newGroup(t *testing.T, names ...string) *tasks.Group {
	t.Helper()

	signatures := make([]*tasks.Signature, len(names))
	for i, name := range names {
		signatures[i] = &tasks.Signature{Name: name}
	}
	group, err := tasks.NewGroup(signatures...)
	require.NoError(t, err)
	return group
}

func TestSendGroupPublishError(t *testing.T) {
	t.Parallel()

	for _, sendConcurrency := range []int{0, 2, 10} {
		broker := &groupBroker{failed: make(chan struct{})}
		server := machinery.NewServer(&config.Config{}, broker, eagerbackend.New(), eagerlock.New())

		results, err := server.SendGroup(newGroup(t, "unavailable", "task", "task", "task"), sendConcurrency)
		assert.ErrorIs(t, err, errUnavailable)
		assert.EqualError(t, err, "Publish message error: unavailable")

		// The other tasks are not cancelled, so their results have to be available
		require.Len(t, results, 4)
		assert.Nil(t, results[0])
		assert.False(t, slices.Contains(results[1:], nil), "Results of published tasks are missing")
		assert.Len(t, broker.routingKeys, 3)
	}
}

type pendingErrorBackend struct{ backendsiface.Backend }

func (pendingErrorBackend) SetStatePending(*tasks.Signature) error { return errUnavailable }

func TestSendGroupPendingStateError(t *testing.T) {
	t.Parallel()

	broker := new(groupBroker)
	server := machinery.NewServer(&config.Config{}, broker, pendingErrorBackend{eagerbackend.New()}, eagerlock.New())
	_, err := server.SendGroup(newGroup(t, "task", "task"), 0)
	assert.ErrorIs(t, err, errUnavailable)
	assert.Empty(t, broker.routingKeys, "No task must be sent, as for a single task")
}

func TestPreTaskHandlerOfGroups(t *testing.T) {
	t.Parallel()

	for name, send := range map[string]func(*machinery.Server, *tasks.Group) error{
		"group": func(server *machinery.Server, group *tasks.Group) error {
			_, err := server.SendGroup(group, 0)
			return err
		},
		"chord": func(server *machinery.Server, group *tasks.Group) error {
			chord, err := tasks.NewChord(group, &tasks.Signature{Name: "callback"})
			if err != nil {
				return err
			}
			_, err = server.SendChord(chord, 0)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			broker := new(groupBroker)
			server := machinery.NewServer(&config.Config{}, broker, eagerbackend.New(), eagerlock.New())
			server.SetPreTaskHandler(func(signature *tasks.Signature) {
				signature.RoutingKey = "queue_" + signature.Name
			})
			require.NoError(t, send(server, newGroup(t, "a", "b")))
			assert.ElementsMatch(t, []string{"queue_a", "queue_b"}, broker.routingKeys)
		})
	}
}
