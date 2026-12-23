package machinery_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	eagerbackend "github.com/RichardKnop/machinery/v2/backends/eager"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

var errUnavailable = errors.New("unavailable")

type unavailableBroker struct{ publishRecorder }

func (*unavailableBroker) Publish(context.Context, *tasks.Signature) error { return errUnavailable }

func TestErrorsAreWrapped(t *testing.T) {
	t.Parallel()

	server := machinery.NewServer(&config.Config{}, new(unavailableBroker), eagerbackend.New(), eagerlock.New())
	_, err := server.SendTask(&tasks.Signature{Name: "task"})
	assert.ErrorIs(t, err, errUnavailable)
	assert.EqualError(t, err, "Publish message error: unavailable")

	group, err := tasks.NewGroup(&tasks.Signature{Name: "task"})
	require.NoError(t, err)
	_, err = server.SendGroup(group, 0)
	assert.ErrorIs(t, err, errUnavailable)
}
