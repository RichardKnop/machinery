package sqs_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/RichardKnop/machinery/v2"
	eagerbck "github.com/RichardKnop/machinery/v2/backends/eager"
	"github.com/RichardKnop/machinery/v2/brokers/eager"
	sqsiface "github.com/RichardKnop/machinery/v2/brokers/iface/sqs"
	"github.com/RichardKnop/machinery/v2/brokers/sqs"
	"github.com/RichardKnop/machinery/v2/config"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
	"github.com/RichardKnop/machinery/v2/retry"
	"github.com/RichardKnop/machinery/v2/tasks"
	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

var (
	cnf                  *config.Config
	receiveMessageOutput *awssqs.ReceiveMessageOutput
)

func init() {
	cnf = sqs.NewTestConfig()
	receiveMessageOutput = sqs.ReceiveMessageOutput
}

func TestNewAWSSQSBroker(t *testing.T) {
	t.Parallel()

	testBroker := sqs.NewTestBroker(cnf)

	broker, err := sqs.New(cnf)
	require.NoError(t, err)

	assert.IsType(t, testBroker, broker)
}

func TestPrivateFunc_continueReceivingMessages(t *testing.T) {

	broker := sqs.NewTestBroker(cnf)
	errorBroker := sqs.NewTestErrorBroker()

	qURL := broker.DefaultQueueURLForTest()
	deliveries := make(chan *awssqs.ReceiveMessageOutput)

	// Test the case that a signal was received from stopReceivingChan
	broker.GetStopReceivingChanForTest() <- 1
	whetherContinue, err := broker.ContinueReceivingMessagesForTest(qURL, deliveries)
	assert.False(t, whetherContinue)
	assert.Nil(t, err)

	// Test the default condition
	whetherContinue, err = broker.ContinueReceivingMessagesForTest(qURL, deliveries)
	assert.True(t, whetherContinue)
	assert.Nil(t, err)

	// Test the error
	whetherContinue, err = errorBroker.ContinueReceivingMessagesForTest(qURL, deliveries)
	assert.True(t, whetherContinue)
	assert.NotNil(t, err)

	// Test when there is no message
	outputCopy := *receiveMessageOutput
	receiveMessageOutput.Messages = []types.Message{}
	whetherContinue, err = broker.ContinueReceivingMessagesForTest(qURL, deliveries)
	assert.True(t, whetherContinue)
	assert.Nil(t, err)
	// recover original value
	*receiveMessageOutput = outputCopy
}

func TestPrivateFunc_consume(t *testing.T) {

	server1 := machinery.NewServer(cnf, eager.New(), eagerbck.New(), eagerlock.New())
	pool := make(chan struct{})
	wk := server1.NewWorker("sms_worker", 0)
	deliveries := make(chan *awssqs.ReceiveMessageOutput)
	outputCopy := *receiveMessageOutput
	outputCopy.Messages = []types.Message{}
	go func() { deliveries <- &outputCopy }()

	broker := sqs.NewTestBroker(cnf)

	// an infinite loop will be executed only when there is no error
	err := broker.ConsumeForTest(deliveries, 0, wk, pool)
	assert.NotNil(t, err)
}

func TestPrivateFunc_consumeOne(t *testing.T) {
	server1 := machinery.NewServer(cnf, eager.New(), eagerbck.New(), eagerlock.New())
	wk := server1.NewWorker("sms_worker", 0)
	broker := sqs.NewTestBroker(cnf)

	err := broker.ConsumeOneForTest(receiveMessageOutput, wk)
	assert.Error(t, err)

	outputCopy := *receiveMessageOutput
	outputCopy.Messages = []types.Message{}
	err = broker.ConsumeOneForTest(&outputCopy, wk)
	assert.Error(t, err)

	outputCopy.Messages = []types.Message{
		{
			Body: aws.String("foo message"),
		},
	}
	err = broker.ConsumeOneForTest(&outputCopy, wk)
	assert.Error(t, err)
}

func TestPrivateFunc_consumeOneWithVisibilityHeartBeat(t *testing.T) {

	cfg := sqs.NewTestConfig()
	cfg.SQS.VisibilityHeartBeat = true
	cfg.SQS.VisibilityTimeout = aws.Int(1) // seconds

	mockClient := new(MockSQSAPI)

	cfg.SQS.Client = mockClient

	broker := sqs.NewTestBroker(cfg)

	server1 := machinery.NewServer(cfg, broker, eagerbck.New(), eagerlock.New())

	// Long-running task by two times the visibility timeout. Heartbeats are sent every half
	// of the timeout, finish between two of them so that their number is deterministic.
	err := server1.RegisterTask("test-task", func(ctx context.Context) error {
		time.Sleep(time.Duration(*cfg.SQS.VisibilityTimeout) * 2250 * time.Millisecond)

		return nil
	})
	require.NoError(t, err)

	wk := server1.NewWorker("sms_worker", 0)

	receiveMessageOutput.Messages = []types.Message{
		{
			Body: aws.String(`{"Name": "test-task"}`),
		},
	}

	mockClient.On("ChangeMessageVisibility", mock.AnythingOfType("*sqs.ChangeMessageVisibilityInput")).Return(&awssqs.ChangeMessageVisibilityOutput{}, nil)
	mockClient.On("DeleteMessage", mock.AnythingOfType("*sqs.DeleteMessageInput")).Return(&awssqs.DeleteMessageOutput{}, nil)

	err = broker.ConsumeOneForTest(receiveMessageOutput, wk)
	assert.NoError(t, err)

	time.Sleep(time.Duration(*cfg.SQS.VisibilityTimeout) * time.Second)

	// Assert that ChangeMessageVisibility was called.
	mockClient.AssertNumberOfCalls(t, "ChangeMessageVisibility", 4)
}

func TestPrivateFunc_initializePool(t *testing.T) {

	broker := sqs.NewTestBroker(cnf)

	concurrency := 9
	pool := make(chan struct{}, concurrency)
	broker.InitializePoolForTest(pool, concurrency)
	assert.Len(t, pool, concurrency)
}

func TestPrivateFunc_startConsuming(t *testing.T) {

	server1 := machinery.NewServer(cnf, eager.New(), eagerbck.New(), eagerlock.New())

	wk := server1.NewWorker("sms_worker", 0)
	broker := sqs.NewTestBroker(cnf)

	retryFunc := broker.GetRetryFuncForTest()
	stopChan := broker.GetStopChanForTest()
	retryStopChan := broker.GetRetryStopChanForTest()
	assert.Nil(t, retryFunc)

	broker.StartConsumingForTest("fooTag", 1, wk)
	assert.IsType(t, retryFunc, retry.Closure())
	assert.Equal(t, len(stopChan), 0)
	assert.Equal(t, len(retryStopChan), 0)
}

func TestPrivateFuncDefaultQueueURL(t *testing.T) {

	broker := sqs.NewTestBroker(cnf)

	qURL := broker.DefaultQueueURLForTest()

	assert.EqualValues(t, *qURL, "https://sqs.foo.amazonaws.com.cn/test_queue")
}

func TestPrivateFunc_stopReceiving(t *testing.T) {

	broker := sqs.NewTestBroker(cnf)

	go broker.StopReceivingForTest()

	stopReceivingChan := broker.GetStopReceivingChanForTest()
	assert.NotNil(t, <-stopReceivingChan)
}

func TestPrivateFunc_receiveMessage(t *testing.T) {

	broker := sqs.NewTestBroker(cnf)

	qURL := broker.DefaultQueueURLForTest()
	output, err := broker.ReceiveMessageForTest(qURL)
	assert.Nil(t, err)
	assert.Equal(t, receiveMessageOutput, output)
}

func TestPrivateFunc_consumeDeliveries(t *testing.T) {

	concurrency := 0
	pool := make(chan struct{}, concurrency)
	errorsChan := make(chan error)
	deliveries := make(chan *awssqs.ReceiveMessageOutput)
	server1 := machinery.NewServer(cnf, eager.New(), eagerbck.New(), eagerlock.New())

	wk := server1.NewWorker("sms_worker", 0)
	broker := sqs.NewTestBroker(cnf)

	go func() { deliveries <- receiveMessageOutput }()
	whetherContinue, err := broker.ConsumeDeliveriesForTest(deliveries, concurrency, wk, pool, errorsChan)
	assert.True(t, whetherContinue)
	assert.Nil(t, err)

	go func() { errorsChan <- errors.New("foo error") }()
	whetherContinue, err = broker.ConsumeDeliveriesForTest(deliveries, concurrency, wk, pool, errorsChan)
	assert.False(t, whetherContinue)
	assert.NotNil(t, err)

	go func() { broker.GetStopChanForTest() <- 1 }()
	whetherContinue, err = broker.ConsumeDeliveriesForTest(deliveries, concurrency, wk, pool, errorsChan)
	assert.False(t, whetherContinue)
	assert.Nil(t, err)

	outputCopy := *receiveMessageOutput
	outputCopy.Messages = []types.Message{}
	go func() { deliveries <- &outputCopy }()
	whetherContinue, err = broker.ConsumeDeliveriesForTest(deliveries, concurrency, wk, pool, errorsChan)
	e := <-errorsChan
	assert.True(t, whetherContinue)
	assert.NotNil(t, e)
	assert.Nil(t, err)

	// using a wait group and a channel to fix the racing problem
	var wg sync.WaitGroup
	wg.Add(1)
	nextStep := make(chan bool, 1)
	go func() {
		defer wg.Done()
		// nextStep <- true runs after defer wg.Done(), to make sure the next go routine runs after this go routine
		nextStep <- true
		deliveries <- receiveMessageOutput
	}()
	if <-nextStep {
		// <-pool will block the routine in the following steps, so pool <- struct{}{} will be executed for sure
		go func() { wg.Wait(); pool <- struct{}{} }()
	}
	whetherContinue, err = broker.ConsumeDeliveriesForTest(deliveries, concurrency, wk, pool, errorsChan)
	// the pool shouldn't be consumed
	p := <-pool
	assert.True(t, whetherContinue)
	assert.NotNil(t, p)
	assert.Nil(t, err)
}

func TestPrivateFunc_deleteOne(t *testing.T) {

	broker := sqs.NewTestBroker(cnf)
	errorBroker := sqs.NewTestErrorBroker()

	err := broker.DeleteOneForTest(receiveMessageOutput)
	assert.Nil(t, err)

	err = errorBroker.DeleteOneForTest(receiveMessageOutput)
	assert.NotNil(t, err)
}

func Test_CustomQueueName(t *testing.T) {

	server1 := machinery.NewServer(cnf, eager.New(), eagerbck.New(), eagerlock.New())

	broker := sqs.NewTestBroker(cnf)

	wk := server1.NewWorker("test-worker", 0)
	qURL := broker.GetQueueURLForTest(wk)
	assert.Equal(t, qURL, broker.DefaultQueueURLForTest(), "")

	wk2 := server1.NewCustomQueueWorker("test-worker", 0, "my-custom-queue")
	qURL2 := broker.GetQueueURLForTest(wk2)
	assert.Equal(t, qURL2, broker.GetCustomQueueURL("my-custom-queue"), "")
}

func TestPrivateFunc_consumeWithConcurrency(t *testing.T) {

	msg := `{
			"UUID": "uuid-dummy-task",
			"Name": "test-task",
			"RoutingKey": "dummy-routing"
		}
		`

	testResp := "47f8b355-5115-4b45-b33a-439016400411"
	output := make(chan string) // The output channel

	cnf.ResultBackend = "eager"
	server1 := machinery.NewServer(cnf, eager.New(), eagerbck.New(), eagerlock.New())

	err := server1.RegisterTask("test-task", func(ctx context.Context) error {
		output <- testResp

		return nil
	})

	broker := sqs.NewTestBroker(cnf)

	broker.SetRegisteredTaskNames([]string{"test-task"})
	assert.NoError(t, err)
	pool := make(chan struct{}, 1)
	pool <- struct{}{}
	wk := server1.NewWorker("sms_worker", 1)
	deliveries := make(chan *awssqs.ReceiveMessageOutput)
	outputCopy := *receiveMessageOutput
	outputCopy.Messages = []types.Message{
		{
			MessageId: aws.String("test-sqs-msg1"),
			Body:      aws.String(msg),
		},
	}

	go func() {
		deliveries <- &outputCopy

	}()

	go func() {
		err = broker.ConsumeForTest(deliveries, 1, wk, pool)
	}()

	select {
	case resp := <-output:
		assert.Equal(t, testResp, resp)

	case <-time.After(10 * time.Second):
		// call timed out
		t.Fatal("task not processed in 10 seconds")
	}
}

func TestPublishRoundsDelayUp(t *testing.T) {
	for _, tc := range []struct {
		delay    time.Duration
		expected int32
	}{
		{-time.Second, 0},
		{100 * time.Millisecond, 1},
		{1500 * time.Millisecond, 2},
		{15 * time.Minute, 900}, // maximum supported by SQS
	} {
		t.Run(tc.delay.String(), func(t *testing.T) {
			client := new(MockSQSAPI)
			client.On("SendMessage", mock.Anything).Return(&awssqs.SendMessageOutput{MessageId: aws.String("id")}, nil)
			cfg := sqs.NewTestConfig()
			cfg.SQS.Client = client

			eta := time.Now().UTC().Add(tc.delay)
			require.NoError(t, sqs.NewTestBroker(cfg).Publish(context.Background(), &tasks.Signature{ETA: &eta}))

			input := client.Calls[0].Arguments.Get(0).(*awssqs.SendMessageInput)
			assert.Equal(t, tc.expected, input.DelaySeconds)
		})
	}
}

func TestStartConsumingWithUnlimitedConcurrency(t *testing.T) {
	const parallel = 5

	client := new(MockSQSAPI)
	client.On("ReceiveMessage", mock.Anything).After(time.Millisecond).Return(&awssqs.ReceiveMessageOutput{
		Messages: []types.Message{{Body: aws.String(`{"Name": "test-task"}`)}},
	}, nil)
	client.On("DeleteMessage", mock.Anything).Return(&awssqs.DeleteMessageOutput{}, nil)

	cfg := sqs.NewTestConfig()
	cfg.SQS.Client = client
	broker := sqs.NewTestBroker(cfg)
	server := machinery.NewServer(cfg, broker, eagerbck.New(), eagerlock.New())

	started := make(chan struct{})
	release := make(chan struct{})
	require.NoError(t, server.RegisterTask("test-task", func() error {
		select {
		case started <- struct{}{}:
		case <-release:
		}
		<-release
		return nil
	}))

	consuming := make(chan struct{})
	go func() {
		defer close(consuming)
		broker.StartConsuming("test", 0, server.NewWorker("test", 0))
	}()

	// None of the tasks can finish yet, so all of them have to run at the same time
	for i := 0; i < parallel; i++ {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d tasks running in parallel, expected %d", i, parallel)
		}
	}
	close(release)

	// Messages keep coming, it must be possible to stop regardless
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		broker.StopConsuming()
	}()
	for _, c := range []chan struct{}{stopped, consuming} {
		select {
		case <-c:
		case <-time.After(5 * time.Second):
			t.Fatal("broker did not stop in time")
		}
	}
}

// MockSQSAPI is a mock implementation of the sqsiface.SQSAPI interface
type MockSQSAPI struct {
	mock.Mock

	sqsiface.API
}

func (m *MockSQSAPI) ReceiveMessage(ctx context.Context, input *awssqs.ReceiveMessageInput, opts ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error) {
	args := m.Called(input)
	return args.Get(0).(*awssqs.ReceiveMessageOutput), args.Error(1)
}

func (m *MockSQSAPI) SendMessage(ctx context.Context, input *awssqs.SendMessageInput, opts ...func(*awssqs.Options)) (*awssqs.SendMessageOutput, error) {
	args := m.Called(input)
	return args.Get(0).(*awssqs.SendMessageOutput), args.Error(1)
}

func (m *MockSQSAPI) DeleteMessage(ctx context.Context, input *awssqs.DeleteMessageInput, opts ...func(*awssqs.Options)) (*awssqs.DeleteMessageOutput, error) {
	args := m.Called(input)
	return args.Get(0).(*awssqs.DeleteMessageOutput), args.Error(1)
}

func (m *MockSQSAPI) ChangeMessageVisibility(ctx context.Context, input *awssqs.ChangeMessageVisibilityInput, opts ...func(*awssqs.Options)) (*awssqs.ChangeMessageVisibilityOutput, error) {
	args := m.Called(input)
	return args.Get(0).(*awssqs.ChangeMessageVisibilityOutput), args.Error(1)
}
