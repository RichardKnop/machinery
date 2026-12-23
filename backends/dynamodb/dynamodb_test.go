package dynamodb_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/RichardKnop/machinery/v2/backends/dynamodb"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/tasks"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNew(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"TableNames": ["task_states", "group_metas"]}`))
	}))
	defer server.Close()

	cnf := dynamodb.NewTestConfig()
	cnf.DynamoDB.Client = awsdynamodb.New(awsdynamodb.Options{
		BaseEndpoint: aws.String(server.URL),
		Region:       "us-west-2",
		Credentials:  aws.AnonymousCredentials{},
	})

	backend, err := dynamodb.New(cnf)
	require.NoError(t, err)
	assert.IsType(t, new(dynamodb.Backend), backend)
}

func TestInitGroup(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	errBackend := dynamodb.NewTestErrBackend()
	groupUUID := "testGroupUUID"
	taskUUIDs := []string{"testTaskUUID1", "testTaskUUID2", "testTaskUUID3"}
	log.INFO.Println(backend.GetConfig())

	err := backend.InitGroup(groupUUID, taskUUIDs)
	assert.Nil(t, err)

	err = errBackend.InitGroup(groupUUID, taskUUIDs)
	assert.NotNil(t, err)

	// assert proper TTL value is set in InitGroup()
	backend.GetConfig().ResultsExpireIn = 3 * 3600 // results should expire after 3 hours
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	// Override DynamoDB PutItem() behavior
	var isPutItemCalled bool
	client.PutItemOverride = func(ctx context.Context, input *awsdynamodb.PutItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.PutItemOutput, error) {
		isPutItemCalled = true
		assert.NotNil(t, input)

		actualTTLStr := input.Item["TTL"].(*types.AttributeValueMemberN).Value
		expectedTTLTime := time.Now().Add(3 * time.Hour)
		assertTTLValue(t, expectedTTLTime, actualTTLStr)

		return &awsdynamodb.PutItemOutput{}, nil
	}
	err = backend.InitGroup(groupUUID, taskUUIDs)
	assert.Nil(t, err)
	assert.True(t, isPutItemCalled)
}

func assertTTLValue(t *testing.T, expectedTTLTime time.Time, actualEncodedTTLValue string) {
	actualTTLTimestamp, err := strconv.ParseInt(actualEncodedTTLValue, 10, 64)
	assert.Nil(t, err)
	actualTTLTime := time.Unix(actualTTLTimestamp, 0)
	assert.WithinDuration(t, expectedTTLTime, actualTTLTime, time.Second)
}

func TestGroupCompleted(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	tableName := backend.GetConfig().DynamoDB.TaskStatesTable
	// Override DynamoDB BatchGetItem() behavior
	var isBatchGetItemCalled bool
	client.BatchGetItemOverride = func(ctx context.Context, input *awsdynamodb.BatchGetItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.BatchGetItemOutput, error) {
		isBatchGetItemCalled = true
		assert.NotNil(t, input)
		assert.Nil(t, validateBatchGetItemInput(input))

		return &awsdynamodb.BatchGetItemOutput{
			Responses: map[string][]map[string]types.AttributeValue{
				tableName: {
					{"State": &types.AttributeValueMemberS{Value: tasks.StateSuccess}},
					{"State": &types.AttributeValueMemberS{Value: tasks.StateSuccess}},
					{"State": &types.AttributeValueMemberS{Value: tasks.StateFailure}},
				},
			},
		}, nil
	}
	groupUUID := "testGroupUUID"
	isCompleted, err := backend.GroupCompleted(groupUUID, 3)
	assert.Nil(t, err)
	assert.True(t, isCompleted)
	assert.True(t, isBatchGetItemCalled)
}
func TestGroupCompletedReturnsError(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	client.BatchGetItemOverride = func(ctx context.Context, input *awsdynamodb.BatchGetItemInput, ops ...func(options *awsdynamodb.Options)) (*awsdynamodb.BatchGetItemOutput, error) {
		return nil, fmt.Errorf("Simulating error from AWS")
	}
	isCompleted, err := backend.GroupCompleted("test", 3)
	assert.NotNil(t, err)
	assert.False(t, isCompleted)
}

// TestGroupCompletedReturnsFalse tests that the GroupCompleted() returns false when some tasks have not yet finished.
func TestGroupCompletedReturnsFalse(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	tableName := backend.GetConfig().DynamoDB.TaskStatesTable
	// Override DynamoDB BatchGetItem() behavior
	client.BatchGetItemOverride = func(ctx context.Context, _ *awsdynamodb.BatchGetItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.BatchGetItemOutput, error) {
		return &awsdynamodb.BatchGetItemOutput{
			Responses: map[string][]map[string]types.AttributeValue{
				tableName: {
					{"State": &types.AttributeValueMemberS{Value: tasks.StateSuccess}},
					{"State": &types.AttributeValueMemberS{Value: tasks.StateFailure}},
					{"State": &types.AttributeValueMemberS{Value: tasks.StatePending}},
				},
			},
		}, nil
	}
	isCompleted, err := backend.GroupCompleted("testGroup", 3)
	assert.Nil(t, err)
	assert.False(t, isCompleted)
}

// TestGroupCompletedReturnsFalse tests that the GroupCompleted() retries the the request until MaxFetchAttempts before returning an error
func TestGroupCompletedRetries(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	tableName := backend.GetConfig().DynamoDB.TaskStatesTable
	// Override DynamoDB BatchGetItem() behavior
	var countBatchGetItemAPICalls int
	client.BatchGetItemOverride = func(ctx context.Context, _ *awsdynamodb.BatchGetItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.BatchGetItemOutput, error) {
		countBatchGetItemAPICalls++

		return &awsdynamodb.BatchGetItemOutput{
			Responses: map[string][]map[string]types.AttributeValue{
				tableName: {
					{"State": &types.AttributeValueMemberS{Value: tasks.StateSuccess}},
				},
			},
			UnprocessedKeys: map[string]types.KeysAndAttributes{
				tableName: {
					Keys: []map[string]types.AttributeValue{
						{"TaskUUID": &types.AttributeValueMemberS{Value: "unfetchedTaskUUID1"}},
						{"TaskUUID": &types.AttributeValueMemberS{Value: "unfetchedTaskUUID2"}},
					},
				},
			},
		}, nil
	}
	_, err := backend.GroupCompleted("testGroup", 3)
	assert.NotNil(t, err)
	assert.Equal(t, dynamodb.MaxFetchAttempts, countBatchGetItemAPICalls)
}

// TestGroupCompletedReturnsFalse tests that the GroupCompleted() retries the the request and returns success if all keys are fetched on retries.
func TestGroupCompletedRetrieSuccess(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	tableName := backend.GetConfig().DynamoDB.TaskStatesTable
	// Override DynamoDB BatchGetItem() behavior
	var countBatchGetItemAPICalls int
	client.BatchGetItemOverride = func(ctx context.Context, _ *awsdynamodb.BatchGetItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.BatchGetItemOutput, error) {
		countBatchGetItemAPICalls++

		// simulate unfetched keys on 1st attempt.
		if countBatchGetItemAPICalls == 1 {
			return &awsdynamodb.BatchGetItemOutput{
				Responses: map[string][]map[string]types.AttributeValue{
					tableName: {}, // no keys returned in this attempt.
				},
				UnprocessedKeys: map[string]types.KeysAndAttributes{
					tableName: {
						Keys: []map[string]types.AttributeValue{
							{"TaskUUID": &types.AttributeValueMemberS{Value: "unfetchedTaskUUID1"}},
							{"TaskUUID": &types.AttributeValueMemberS{Value: "unfetchedTaskUUID2"}},
							{"TaskUUID": &types.AttributeValueMemberS{Value: "unfetchedTaskUUID3"}},
						},
					},
				},
			}, nil

		}

		// Return all keys in subsequent attempts.
		return &awsdynamodb.BatchGetItemOutput{
			Responses: map[string][]map[string]types.AttributeValue{
				tableName: {
					{"State": &types.AttributeValueMemberS{Value: tasks.StateSuccess}},
					{"State": &types.AttributeValueMemberS{Value: tasks.StateSuccess}},
					{"State": &types.AttributeValueMemberS{Value: tasks.StateSuccess}},
				},
			},
		}, nil
	}
	isCompleted, err := backend.GroupCompleted("testGroup", 3)
	assert.Nil(t, err)
	assert.True(t, isCompleted)
	assert.Equal(t, 2, countBatchGetItemAPICalls)
}

func TestPrivateFuncGetGroupMeta(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	errBackend := dynamodb.NewTestErrBackend()
	groupUUID := "testGroupUUID"
	meta, err := backend.GetGroupMetaForTest(groupUUID)
	item := tasks.GroupMeta{
		GroupUUID:      "testGroupUUID",
		Lock:           false,
		ChordTriggered: false,
		TaskUUIDs: []string{
			"testTaskUUID1",
			"testTaskUUID2",
			"testTaskUUID3",
		},
	}
	assert.Nil(t, err)
	assert.EqualValues(t, item, *meta)
	_, err = errBackend.GetGroupMetaForTest(groupUUID)
	assert.NotNil(t, err)
}

func TestPrivateFuncUnmarshalTaskStateGetItemResult(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	errBackend := dynamodb.NewTestErrBackend()
	result := awsdynamodb.GetItemOutput{
		Item: map[string]types.AttributeValue{
			"Error": &types.AttributeValueMemberNULL{
				Value: true,
			},
			"State": &types.AttributeValueMemberS{
				Value: tasks.StatePending,
			},
			"TaskUUID": &types.AttributeValueMemberS{
				Value: "testTaskUUID1",
			},
			"Results:": &types.AttributeValueMemberNULL{
				Value: true,
			},
		},
	}

	invalidResult := awsdynamodb.GetItemOutput{
		Item: map[string]types.AttributeValue{
			"Error": &types.AttributeValueMemberBOOL{
				Value: true,
			},
			"State": &types.AttributeValueMemberS{
				Value: tasks.StatePending,
			},
			"TaskUUID": &types.AttributeValueMemberS{
				Value: "testTaskUUID1",
			},
			"Results:": &types.AttributeValueMemberBOOL{
				Value: true,
			},
		},
	}

	item := tasks.TaskState{
		TaskUUID: "testTaskUUID1",
		Results:  nil,
		State:    tasks.StatePending,
		Error:    "",
	}
	state, err := errBackend.UnmarshalTaskStateGetItemResultForTest(&result)
	assert.Nil(t, err)
	assert.EqualValues(t, item, *state)

	_, err = backend.UnmarshalTaskStateGetItemResultForTest(nil)
	assert.NotNil(t, err)

	_, err = backend.UnmarshalTaskStateGetItemResultForTest(&invalidResult)
	assert.NotNil(t, err)

}

func TestPrivateFuncUnmarshalGroupMetaGetItemResult(t *testing.T) {
	t.Parallel()

	errBackend := dynamodb.NewTestErrBackend()
	result := awsdynamodb.GetItemOutput{
		Item: map[string]types.AttributeValue{
			"TaskUUIDs": &types.AttributeValueMemberL{
				Value: []types.AttributeValue{
					&types.AttributeValueMemberS{
						Value: "testTaskUUID1",
					},
					&types.AttributeValueMemberS{
						Value: "testTaskUUID2",
					},
					&types.AttributeValueMemberS{
						Value: "testTaskUUID3",
					},
				},
			},
			"ChordTriggered": &types.AttributeValueMemberBOOL{
				Value: false,
			},
			"GroupUUID": &types.AttributeValueMemberS{
				Value: "testGroupUUID",
			},
			"Lock": &types.AttributeValueMemberBOOL{
				Value: false,
			},
		},
	}

	invalidResult := awsdynamodb.GetItemOutput{
		Item: map[string]types.AttributeValue{
			"TaskUUIDs": &types.AttributeValueMemberL{
				Value: []types.AttributeValue{
					&types.AttributeValueMemberS{
						Value: "testTaskUUID1",
					},
					&types.AttributeValueMemberS{
						Value: "testTaskUUID2",
					},
					&types.AttributeValueMemberS{
						Value: "testTaskUUID3",
					},
				},
			},
			"ChordTriggered": &types.AttributeValueMemberS{
				Value: "false", // this attribute is invalid
			},
			"GroupUUID": &types.AttributeValueMemberS{
				Value: "testGroupUUID",
			},
			"Lock": &types.AttributeValueMemberBOOL{
				Value: false,
			},
		},
	}

	item := tasks.GroupMeta{
		GroupUUID:      "testGroupUUID",
		Lock:           false,
		ChordTriggered: false,
		TaskUUIDs: []string{
			"testTaskUUID1",
			"testTaskUUID2",
			"testTaskUUID3",
		},
	}
	meta, err := errBackend.UnmarshalGroupMetaGetItemResultForTest(&result)
	assert.Nil(t, err)
	assert.EqualValues(t, item, *meta)
	_, err = errBackend.UnmarshalGroupMetaGetItemResultForTest(nil)
	assert.NotNil(t, err)

	_, err = errBackend.UnmarshalGroupMetaGetItemResultForTest(&invalidResult)
	assert.NotNil(t, err)

}

func TestPrivateFuncSetTaskState(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	errBackend := dynamodb.NewTestErrBackend()
	signature := &tasks.Signature{
		Name: "Test",
		Args: []tasks.Arg{
			{
				Type:  "int64",
				Value: 1,
			},
		},
	}
	state := tasks.NewPendingTaskState(signature)
	err := errBackend.SetTaskStateForTest(state)
	assert.NotNil(t, err)
	err = backend.SetTaskStateForTest(state)
	assert.Nil(t, err)
}

// verifyUpdateInput is a helper function to verify valid dynamoDB update input.
func verifyUpdateInput(t *testing.T, input *awsdynamodb.UpdateItemInput, expectedTaskID string, expectedState string, expectedTTLTime time.Time) {
	assert.NotNil(t, input)

	// verify task ID
	assert.Equal(t, expectedTaskID, input.Key["TaskUUID"].(*types.AttributeValueMemberS).Value)

	// verify task state
	assert.Equal(t, expectedState, input.ExpressionAttributeValues[":s"].(*types.AttributeValueMemberS).Value)

	// Verify TTL
	if !expectedTTLTime.IsZero() {
		actualTTLStr := input.ExpressionAttributeValues[":t"].(*types.AttributeValueMemberN).Value
		assertTTLValue(t, expectedTTLTime, actualTTLStr)
	}
}

func TestSetStateSuccess(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	signature := &tasks.Signature{UUID: "testTaskUUID"}

	// assert correct task ID, state and TTL value is set in SetStateSuccess()
	backend.GetConfig().ResultsExpireIn = 3 * 3600 // results should expire after 3 hours
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	// Override DynamoDB UpdateItem() behavior
	var isUpdateItemCalled bool
	client.UpdateItemOverride = func(ctx context.Context, input *awsdynamodb.UpdateItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.UpdateItemOutput, error) {
		isUpdateItemCalled = true
		verifyUpdateInput(t, input, signature.UUID, tasks.StateSuccess, time.Now().Add(3*time.Hour))
		return &awsdynamodb.UpdateItemOutput{}, nil
	}

	err := backend.SetStateSuccess(signature, nil)
	assert.Nil(t, err)
	assert.True(t, isUpdateItemCalled)
}

func TestSetStateFailure(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	signature := &tasks.Signature{UUID: "testTaskUUID"}

	// assert correct task ID, state and TTL value is set in SetStateFailure()
	backend.GetConfig().ResultsExpireIn = 2 * 3600 // results should expire after 2 hours
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	// Override DynamoDB UpdateItem() behavior
	var isUpdateItemCalled bool
	client.UpdateItemOverride = func(ctx context.Context, input *awsdynamodb.UpdateItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.UpdateItemOutput, error) {
		isUpdateItemCalled = true
		verifyUpdateInput(t, input, signature.UUID, tasks.StateFailure, time.Now().Add(2*time.Hour))
		return &awsdynamodb.UpdateItemOutput{}, nil
	}

	err := backend.SetStateFailure(signature, "Some error occurred")
	assert.Nil(t, err)
	assert.True(t, isUpdateItemCalled)
}

func TestSetStateReceived(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	signature := &tasks.Signature{UUID: "testTaskUUID"}

	// assert correct task ID, state and *no* TTL value is set in SetStateReceived()
	backend.GetConfig().ResultsExpireIn = 2 * 3600 // results should expire after 2 hours (ignored for this state)
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	var isUpdateItemCalled bool
	client.UpdateItemOverride = func(ctx context.Context, input *awsdynamodb.UpdateItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.UpdateItemOutput, error) {
		isUpdateItemCalled = true
		verifyUpdateInput(t, input, signature.UUID, tasks.StateReceived, time.Time{})
		return &awsdynamodb.UpdateItemOutput{}, nil
	}

	err := backend.SetStateReceived(signature)
	assert.Nil(t, err)
	assert.True(t, isUpdateItemCalled)
}

func TestSetStateStarted(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	signature := &tasks.Signature{UUID: "testTaskUUID"}

	// assert correct task ID, state and *no* TTL value is set in SetStateStarted()
	backend.GetConfig().ResultsExpireIn = 2 * 3600 // results should expire after 2 hours (ignored for this state)
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	var isUpdateItemCalled bool
	client.UpdateItemOverride = func(ctx context.Context, input *awsdynamodb.UpdateItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.UpdateItemOutput, error) {
		isUpdateItemCalled = true
		verifyUpdateInput(t, input, signature.UUID, tasks.StateStarted, time.Time{})
		return &awsdynamodb.UpdateItemOutput{}, nil
	}

	err := backend.SetStateStarted(signature)
	assert.Nil(t, err)
	assert.True(t, isUpdateItemCalled)
}

func TestSetStateRetry(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	signature := &tasks.Signature{UUID: "testTaskUUID"}

	// assert correct task ID, state and *no* TTL value is set in SetStateStarted()
	backend.GetConfig().ResultsExpireIn = 2 * 3600 // results should expire after 2 hours (ignored for this state)
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	var isUpdateItemCalled bool
	client.UpdateItemOverride = func(ctx context.Context, input *awsdynamodb.UpdateItemInput, ops ...func(options *awsdynamodb.Options)) (*awsdynamodb.UpdateItemOutput, error) {
		isUpdateItemCalled = true
		verifyUpdateInput(t, input, signature.UUID, tasks.StateRetry, time.Time{})
		return &awsdynamodb.UpdateItemOutput{}, nil
	}

	err := backend.SetStateRetry(signature)
	assert.Nil(t, err)
	assert.True(t, isUpdateItemCalled)
}

func TestGroupTaskStates(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	expectedStates := map[string]*tasks.TaskState{
		"testTaskUUID1": {
			TaskUUID: "testTaskUUID1",
			Results:  nil,
			State:    tasks.StatePending,
			Error:    "",
		},
		"testTaskUUID2": {
			TaskUUID: "testTaskUUID2",
			Results:  nil,
			State:    tasks.StateStarted,
			Error:    "",
		},
		"testTaskUUID3": {
			TaskUUID: "testTaskUUID3",
			Results:  nil,
			State:    tasks.StateSuccess,
			Error:    "",
		},
	}
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	tableName := backend.GetConfig().DynamoDB.TaskStatesTable
	client.BatchGetItemOverride = func(ctx context.Context, input *awsdynamodb.BatchGetItemInput, ops ...func(options *awsdynamodb.Options)) (*awsdynamodb.BatchGetItemOutput, error) {
		assert.Nil(t, validateBatchGetItemInput(input))

		return &awsdynamodb.BatchGetItemOutput{
			Responses: map[string][]map[string]types.AttributeValue{
				tableName: {
					{
						"TaskUUID": &types.AttributeValueMemberS{Value: "testTaskUUID1"},
						"Results:": &types.AttributeValueMemberNULL{Value: true},
						"State":    &types.AttributeValueMemberS{Value: tasks.StatePending},
						"Error":    &types.AttributeValueMemberNULL{Value: true},
					},
					{
						"TaskUUID": &types.AttributeValueMemberS{Value: "testTaskUUID2"},
						"Results:": &types.AttributeValueMemberNULL{Value: true},
						"State":    &types.AttributeValueMemberS{Value: tasks.StateStarted},
						"Error":    &types.AttributeValueMemberNULL{Value: true},
					},
					{
						"TaskUUID": &types.AttributeValueMemberS{Value: "testTaskUUID3"},
						"Results:": &types.AttributeValueMemberNULL{Value: true},
						"State":    &types.AttributeValueMemberS{Value: tasks.StateSuccess},
						"Error":    &types.AttributeValueMemberNULL{Value: true},
					},
				},
			},
		}, nil
	}

	states, err := backend.GroupTaskStates("testGroupUUID", 3)
	assert.Nil(t, err)
	for _, s := range states {
		assert.EqualValues(t, *s, *expectedStates[s.TaskUUID])
	}
}

func TestTriggerChord(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	errBackend := dynamodb.NewTestErrBackend()
	groupUUID := "testGroupUUID"
	triggered, err := backend.TriggerChord(groupUUID)
	assert.Nil(t, err)
	assert.True(t, triggered)

	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	client.UpdateItemOverride = func(context.Context, *awsdynamodb.UpdateItemInput, ...func(*awsdynamodb.Options)) (*awsdynamodb.UpdateItemOutput, error) {
		return nil, &types.ConditionalCheckFailedException{}
	}
	triggered, err = backend.TriggerChord(groupUUID)
	assert.NoError(t, err)
	assert.False(t, triggered, "already triggered")

	triggered, err = errBackend.TriggerChord(groupUUID)
	assert.Error(t, err)
	assert.False(t, triggered)
}

func TestGetState(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	taskUUID := "testTaskUUID1"
	expectedState := &tasks.TaskState{
		TaskUUID: "testTaskUUID1",
		Results:  nil,
		State:    tasks.StatePending,
		Error:    "",
	}
	client := backend.GetClient().(*dynamodb.TestDynamoDBClient)
	client.GetItemOverride = func(ctx context.Context, input *awsdynamodb.GetItemInput, ops ...func(*awsdynamodb.Options)) (*awsdynamodb.GetItemOutput, error) {
		return &awsdynamodb.GetItemOutput{
			Item: map[string]types.AttributeValue{
				"TaskUUID": &types.AttributeValueMemberS{Value: "testTaskUUID1"},
				"Results:": &types.AttributeValueMemberNULL{Value: true},
				"State":    &types.AttributeValueMemberS{Value: tasks.StatePending},
				"Error":    &types.AttributeValueMemberNULL{Value: false},
			},
		}, nil
	}

	state, err := backend.GetState(taskUUID)
	assert.Nil(t, err)
	assert.EqualValues(t, expectedState, state)
}

func TestPurgeState(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	errBackend := dynamodb.NewTestErrBackend()
	taskUUID := "testTaskUUID1"
	err := backend.PurgeState(taskUUID)
	assert.Nil(t, err)

	err = errBackend.PurgeState(taskUUID)
	assert.NotNil(t, err)
}

func TestPurgeGroupMeta(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	errBackend := dynamodb.NewTestErrBackend()
	groupUUID := "GroupUUID"
	err := backend.PurgeGroupMeta(groupUUID)
	assert.Nil(t, err)

	err = errBackend.PurgeGroupMeta(groupUUID)
	assert.NotNil(t, err)
}

func TestPrivateFuncUpdateToFailureStateWithError(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	signature := &tasks.Signature{
		Name: "Test",
		Args: []tasks.Arg{
			{
				Type:  "int64",
				Value: 1,
			},
		},
	}

	state := tasks.NewFailureTaskState(signature, "This is an error")
	err := backend.UpdateToFailureStateWithErrorForTest(state)
	assert.Nil(t, err)
}

func TestPrivateFuncTableExistsForTest(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	tables := []string{"foo"}
	assert.False(t, backend.TableExistsForTest("bar", tables))
	assert.True(t, backend.TableExistsForTest("foo", tables))
}

func TestPrivateFuncCheckRequiredTablesIfExistForTest(t *testing.T) {
	t.Parallel()

	backend := dynamodb.NewTestBackend()
	errBackend := dynamodb.NewTestErrBackend()
	err := backend.CheckRequiredTablesIfExistForTest()
	assert.Nil(t, err)
	taskTable := backend.GetConfig().DynamoDB.TaskStatesTable
	groupTable := backend.GetConfig().DynamoDB.GroupMetasTable
	err = errBackend.CheckRequiredTablesIfExistForTest()
	assert.NotNil(t, err)
	backend.GetConfig().DynamoDB.TaskStatesTable = "foo"
	err = backend.CheckRequiredTablesIfExistForTest()
	assert.NotNil(t, err)
	backend.GetConfig().DynamoDB.TaskStatesTable = taskTable
	backend.GetConfig().DynamoDB.GroupMetasTable = "foo"
	err = backend.CheckRequiredTablesIfExistForTest()
	assert.NotNil(t, err)
	backend.GetConfig().DynamoDB.GroupMetasTable = groupTable
}

func validateBatchGetItemInput(input *awsdynamodb.BatchGetItemInput) error {
	if input == nil {
		return fmt.Errorf("input is nil")
	}
	if len(input.RequestItems) == 0 {
		return fmt.Errorf("RequestItems cannot be empty")
	}
	for tableName, keysAndAttributes := range input.RequestItems {
		if tableName == "" {
			return fmt.Errorf("table name cannot be empty")
		}
		if len(keysAndAttributes.Keys) == 0 {
			return fmt.Errorf("Keys for table %s cannot be empty", tableName)
		}
	}
	return nil
}
