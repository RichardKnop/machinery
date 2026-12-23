package tasks_test

import (
	"testing"

	"github.com/RichardKnop/machinery/v2/tasks"
	"github.com/stretchr/testify/assert"
)

func TestNewChain(t *testing.T) {
	t.Parallel()

	task1 := tasks.Signature{
		Name: "foo",
		Args: []tasks.Arg{
			{
				Type:  "float64",
				Value: interface{}(1),
			},
			{
				Type:  "float64",
				Value: interface{}(1),
			},
		},
	}

	task2 := tasks.Signature{
		Name: "bar",
		Args: []tasks.Arg{
			{
				Type:  "float64",
				Value: interface{}(5),
			},
			{
				Type:  "float64",
				Value: interface{}(6),
			},
		},
	}

	task3 := tasks.Signature{
		Name: "qux",
		Args: []tasks.Arg{
			{
				Type:  "float64",
				Value: interface{}(4),
			},
		},
	}

	chain, err := tasks.NewChain(&task1, &task2, &task3)
	if err != nil {
		t.Fatal(err)
	}

	firstTask := chain.Tasks[0]

	assert.Equal(t, "foo", firstTask.Name)
	assert.Equal(t, "bar", firstTask.OnSuccess[0].Name)
	assert.Equal(t, "qux", firstTask.OnSuccess[0].OnSuccess[0].Name)
}

func TestNewChainKeepsSuccessCallbacks(t *testing.T) {
	t.Parallel()

	callback1, callback2 := &tasks.Signature{Name: "callback1"}, &tasks.Signature{Name: "callback2"}
	// Has room for another callback, which must not be written to
	shared := append(make([]*tasks.Signature, 0, 2), callback1)
	task1 := &tasks.Signature{Name: "task1", OnSuccess: shared}
	task2 := &tasks.Signature{Name: "task2"}
	task3 := &tasks.Signature{Name: "task3", OnSuccess: []*tasks.Signature{callback2}}

	// The second time nothing changes
	for i := 0; i < 2; i++ {
		_, err := tasks.NewChain(task1, task2, task3)
		assert.NoError(t, err)

		assert.Equal(t, []*tasks.Signature{callback1, task2}, task1.OnSuccess)
		assert.Equal(t, []*tasks.Signature{task3}, task2.OnSuccess)
		assert.Equal(t, []*tasks.Signature{callback2}, task3.OnSuccess)
		assert.Nil(t, shared[:2][1])
	}
}
