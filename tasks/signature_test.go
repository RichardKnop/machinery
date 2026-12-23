package tasks_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/RichardKnop/machinery/v2/tasks"
)

func TestCopySignatures(t *testing.T) {
	t.Parallel()

	eta := time.Now().UTC().Add(time.Hour)
	newSignature := func() *tasks.Signature {
		return &tasks.Signature{
			UUID:          "uuid",
			Name:          "task",
			ETA:           &eta,
			Args:          []tasks.Arg{{Type: "[]int64", Value: []int64{1, 2}}},
			Headers:       tasks.Headers{"key": "value"},
			OnSuccess:     []*tasks.Signature{{Name: "success", Args: []tasks.Arg{}, Headers: tasks.Headers{}, OnSuccess: []*tasks.Signature{}, OnError: []*tasks.Signature{}}},
			OnError:       []*tasks.Signature{},
			ChordCallback: &tasks.Signature{Name: "callback", Args: []tasks.Arg{}, Headers: tasks.Headers{}, OnSuccess: []*tasks.Signature{}, OnError: []*tasks.Signature{}},
			RetryCount:    3,
		}
	}

	original := newSignature()
	copies := tasks.CopySignatures(original, &tasks.Signature{Name: "other"})
	assert.Len(t, copies, 2)
	assert.Equal(t, original, copies[0])
	assert.Equal(t, "other", copies[1].Name)

	// Changing the copy does not change the original
	copies[0].Args[0].Value.([]int64)[0] = 5
	copies[0].Args = append(copies[0].Args, tasks.Arg{Type: "bool", Value: true})
	copies[0].Headers["key"] = "changed"
	copies[0].OnSuccess[0].Name = "changed"
	copies[0].ChordCallback.Name = "changed"
	*copies[0].ETA = time.Time{}
	assert.Equal(t, newSignature(), original)
}
