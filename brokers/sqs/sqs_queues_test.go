package sqs_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2"
	eagerbck "github.com/RichardKnop/machinery/v2/backends/eager"
	sqsiface "github.com/RichardKnop/machinery/v2/brokers/iface/sqs"
	"github.com/RichardKnop/machinery/v2/brokers/sqs"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// fakeQueues has one message in each queue, whose receipt handle is the URL of the queue
type fakeQueues struct {
	sqsiface.API

	mutex    sync.Mutex
	received map[string]bool
	extended map[string]string
	deleted  map[string]string
}

func (q *fakeQueues) ReceiveMessage(_ context.Context, input *awssqs.ReceiveMessageInput, _ ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()

	if q.received[*input.QueueUrl] {
		time.Sleep(time.Millisecond)
		return &awssqs.ReceiveMessageOutput{}, nil
	}
	q.received[*input.QueueUrl] = true
	return &awssqs.ReceiveMessageOutput{Messages: []types.Message{{
		Body:          aws.String(`{"Name": "task"}`),
		ReceiptHandle: input.QueueUrl,
	}}}, nil
}

func (q *fakeQueues) ChangeMessageVisibility(_ context.Context, input *awssqs.ChangeMessageVisibilityInput, _ ...func(*awssqs.Options)) (*awssqs.ChangeMessageVisibilityOutput, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()

	q.extended[*input.ReceiptHandle] = *input.QueueUrl
	return &awssqs.ChangeMessageVisibilityOutput{}, nil
}

func (q *fakeQueues) DeleteMessage(_ context.Context, input *awssqs.DeleteMessageInput, _ ...func(*awssqs.Options)) (*awssqs.DeleteMessageOutput, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()

	q.deleted[*input.ReceiptHandle] = *input.QueueUrl
	return &awssqs.DeleteMessageOutput{}, nil
}

func TestWorkersWithDifferentQueues(t *testing.T) {
	t.Parallel()

	queues := &fakeQueues{received: map[string]bool{}, extended: map[string]string{}, deleted: map[string]string{}}
	cnf := sqs.NewTestConfig()
	cnf.NoUnixSignals = true
	cnf.SQS.Client = queues
	cnf.SQS.VisibilityHeartBeat = true
	cnf.SQS.VisibilityTimeout = aws.Int(1) // heartbeats are sent every half of it

	broker := sqs.NewTestBroker(cnf)
	server := machinery.NewServer(cnf, broker, eagerbck.New(), eagerlock.New())
	require.NoError(t, server.RegisterTask("task", func() error {
		time.Sleep(700 * time.Millisecond)
		return nil
	}))

	server.NewWorker("default", 1).LaunchAsync(make(chan error, 1))
	server.NewCustomQueueWorker("first", 1, "first").LaunchAsync(make(chan error, 1))
	server.NewCustomQueueWorker("second", 1, "second").LaunchAsync(make(chan error, 1))

	expected := make(map[string]string)
	for _, name := range []string{cnf.DefaultQueue, "first", "second"} {
		url := *broker.GetCustomQueueURL(name)
		expected[url] = url
	}
	assert.Eventually(t, func() bool {
		queues.mutex.Lock()
		defer queues.mutex.Unlock()
		return len(queues.deleted) == len(expected)
	}, testTimeout, 10*time.Millisecond)
	broker.StopConsuming()

	assert.Equal(t, expected, queues.extended, "heartbeats have to use the queue of the message")
	assert.Equal(t, expected, queues.deleted, "messages have to be deleted from their queue")
}
