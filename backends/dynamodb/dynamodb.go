package dynamodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/RichardKnop/machinery/v2/backends/iface"
	dynamodbiface "github.com/RichardKnop/machinery/v2/backends/iface/dynamodb"
	"github.com/RichardKnop/machinery/v2/common"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/tasks"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

const (
	BatchItemsLimit  = 99
	MaxFetchAttempts = 3
)

// Backend represents a DynamoDB result backend
type Backend struct {
	common.Backend
	cnf    *config.Config
	client dynamodbiface.API
}

// New creates a Backend instance
func New(cnf *config.Config) (iface.Backend, error) {
	backend := &Backend{Backend: common.NewBackend(cnf), cnf: cnf}

	if cnf.DynamoDB != nil && cnf.DynamoDB.Client != nil {
		backend.client = cnf.DynamoDB.Client
	} else {
		cfg, err := awsconfig.LoadDefaultConfig(context.TODO())
		if err != nil {
			return nil, fmt.Errorf("%w: unable to load AWS SDK config: ", err)
		}

		backend.client = dynamodb.NewFromConfig(cfg)
	}

	// Check if needed tables exist
	err := backend.checkRequiredTablesIfExist()
	if err != nil {
		log.Error("Failed to prepare tables", "error", err)
	}

	return backend, nil
}

// InitGroup saves the UUIDs of all tasks of a group
func (b *Backend) InitGroup(groupUUID string, taskUUIDs []string) error {
	meta := tasks.GroupMeta{
		GroupUUID: groupUUID,
		TaskUUIDs: taskUUIDs,
		CreatedAt: time.Now().UTC(),
		TTL:       b.getExpirationTime(),
	}
	av, err := attributevalue.MarshalMap(meta)
	if err != nil {
		log.Error("Failed to marshal a group", "group_uuid", groupUUID, "error", err)
		return err
	}
	input := &dynamodb.PutItemInput{
		Item:      av,
		TableName: aws.String(b.cnf.DynamoDB.GroupMetasTable),
	}
	_, err = b.client.PutItem(context.TODO(), input)

	if err != nil {
		log.Error("Failed to store a group", "group_uuid", groupUUID, "error", err)
		return err
	}
	return nil
}

// GroupCompleted returns true if all tasks of a group have finished
func (b *Backend) GroupCompleted(groupUUID string, groupTaskCount int) (bool, error) {
	groupMeta, err := b.getGroupMeta(groupUUID)
	if err != nil {
		return false, err
	}

	taskStates, err := b.getStates(groupMeta.TaskUUIDs)
	if err != nil {
		return false, err
	}
	var countSuccessTasks = 0
	for _, taskState := range taskStates {
		if taskState.IsCompleted() {
			countSuccessTasks++
		}
	}

	return countSuccessTasks == groupTaskCount, nil
}

// GroupTaskStates returns the states of all tasks of a group
func (b *Backend) GroupTaskStates(groupUUID string, groupTaskCount int) ([]*tasks.TaskState, error) {
	groupMeta, err := b.getGroupMeta(groupUUID)
	if err != nil {
		return nil, err
	}

	return b.getStates(groupMeta.TaskUUIDs)
}

// TriggerChord flags the chord as triggered. Returns false if it has already been triggered,
// including by another task at the same time.
func (b *Backend) TriggerChord(groupUUID string) (bool, error) {
	_, err := b.client.UpdateItem(context.TODO(), &dynamodb.UpdateItemInput{
		TableName: aws.String(b.cnf.DynamoDB.GroupMetasTable),
		Key: map[string]types.AttributeValue{
			"GroupUUID": &types.AttributeValueMemberS{Value: groupUUID},
		},
		ExpressionAttributeNames: map[string]string{
			"#CT": "ChordTriggered",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":triggered":    &types.AttributeValueMemberBOOL{Value: true},
			":notTriggered": &types.AttributeValueMemberBOOL{Value: false},
		},
		ConditionExpression: aws.String("#CT = :notTriggered"),
		UpdateExpression:    aws.String("SET #CT = :triggered"),
	})

	var alreadyTriggered *types.ConditionalCheckFailedException
	if errors.As(err, &alreadyTriggered) {
		return false, nil
	}

	return err == nil, err
}

// SetStatePending updates the state of a task to PENDING
func (b *Backend) SetStatePending(signature *tasks.Signature) error {
	taskState := tasks.NewPendingTaskState(signature)
	// taskUUID is the primary key of the table, so a new task need to be created first, instead of using dynamodb.UpdateItemInput directly
	return b.initTaskState(taskState)
}

// SetStateReceived updates the state of a task to RECEIVED
func (b *Backend) SetStateReceived(signature *tasks.Signature) error {
	taskState := tasks.NewReceivedTaskState(signature)
	return b.setTaskState(taskState)
}

// SetStateStarted updates the state of a task to STARTED
func (b *Backend) SetStateStarted(signature *tasks.Signature) error {
	taskState := tasks.NewStartedTaskState(signature)
	return b.setTaskState(taskState)
}

// SetStateRetry updates the state of a task to RETRY
func (b *Backend) SetStateRetry(signature *tasks.Signature) error {
	taskState := tasks.NewRetryTaskState(signature)
	return b.setTaskState(taskState)
}

// SetStateSuccess updates the state of a task to SUCCESS, and saves its results
func (b *Backend) SetStateSuccess(signature *tasks.Signature, results []*tasks.TaskResult) error {
	taskState := tasks.NewSuccessTaskState(signature, results)
	taskState.TTL = b.getExpirationTime()
	return b.setTaskState(taskState)
}

// SetStateFailure updates the state of a task to FAILURE, and saves its error
func (b *Backend) SetStateFailure(signature *tasks.Signature, err string) error {
	taskState := tasks.NewFailureTaskState(signature, err)
	taskState.TTL = b.getExpirationTime()
	return b.updateToFailureStateWithError(taskState)
}

// GetState returns the state of a task
func (b *Backend) GetState(taskUUID string) (*tasks.TaskState, error) {
	result, err := b.client.GetItem(context.TODO(), &dynamodb.GetItemInput{
		TableName: aws.String(b.cnf.DynamoDB.TaskStatesTable),
		Key: map[string]types.AttributeValue{
			"TaskUUID": &types.AttributeValueMemberS{
				Value: taskUUID,
			},
		},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, err
	}
	if result != nil && len(result.Item) == 0 {
		return nil, fmt.Errorf("Task not found: %s", taskUUID)
	}
	return b.unmarshalTaskStateGetItemResult(result)
}

// getStates returns the current states for the given list of tasks.
// It uses batch fetch API. If any keys fail to fetch, it'll retry with exponential backoff until maxFetchAttempts times.
func (b *Backend) getStates(tasksToFetch []string) ([]*tasks.TaskState, error) {
	fetchedTaskStates := make([]*tasks.TaskState, 0, len(tasksToFetch))
	var unfetchedTaskIDs []string

	// try until all keys are fetched or until we run out of attempts.
	for attempt := 0; len(tasksToFetch) > 0 && attempt < MaxFetchAttempts; attempt++ {
		unfetchedTaskIDs = nil
		for _, batch := range chunkTasks(tasksToFetch, BatchItemsLimit) {
			fetched, unfetched, err := b.batchFetchTaskStates(batch)
			if err != nil {
				return nil, err
			}
			fetchedTaskStates = append(fetchedTaskStates, fetched...)
			unfetchedTaskIDs = append(unfetchedTaskIDs, unfetched...)
		}
		tasksToFetch = unfetchedTaskIDs

		// Check if there were any tasks that were not fetched. If so, retry with exponential backoff.
		if len(unfetchedTaskIDs) > 0 {
			backoffDuration := time.Duration(math.Pow(2, float64(attempt))) * time.Second
			log.Debug("Unable to fetch all keys, retrying", "missing", len(unfetchedTaskIDs), "attempt", attempt+1, "retry_in", backoffDuration)
			time.Sleep(backoffDuration)
		}
	}

	if len(unfetchedTaskIDs) > 0 {
		return nil, fmt.Errorf("Failed to fetch [%d] keys even after retries: [%+v]", len(unfetchedTaskIDs), unfetchedTaskIDs)
	}

	return fetchedTaskStates, nil
}

// batchFetchTaskStates returns the current states of the given tasks by fetching them all in a single batched API.
// DynamoDB's BatchGetItem() can return partial results. If there are any unfetched keys, they are returned as second
// return value so that the caller can retry those keys.
// https://docs.aws.amazon.com/sdk-for-go/api/service/dynamodb/#DynamoDB.BatchGetItem
func (b *Backend) batchFetchTaskStates(taskUUIDs []string) ([]*tasks.TaskState, []string, error) {
	tableName := b.cnf.DynamoDB.TaskStatesTable
	keys := make([]map[string]types.AttributeValue, len(taskUUIDs))
	for i, tid := range taskUUIDs {
		keys[i] = map[string]types.AttributeValue{
			"TaskUUID": &types.AttributeValueMemberS{
				Value: tid,
			},
		}
	}

	input := &dynamodb.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{
			tableName: {
				ConsistentRead: aws.Bool(true),
				Keys:           keys,
			},
		},
	}

	result, err := b.client.BatchGetItem(context.TODO(), input)
	if err != nil {
		return nil, nil, fmt.Errorf("BatchGetItem failed. Error: [%s]", err)
	}

	fetchedKeys, ok := result.Responses[tableName]
	if !ok {
		return nil, nil, fmt.Errorf("no keys returned from the table: [%s]", tableName)
	}

	states := []*tasks.TaskState{}
	if err := attributevalue.UnmarshalListOfMaps(fetchedKeys, &states); err != nil {
		return nil, nil, fmt.Errorf("Got error when unmarshal map. Error: %v", err)
	}

	for _, state := range states {
		decodeResultValues(state)
	}

	// Look for any unprocessed keys
	var unfetchedKeys []string
	if _, ok = result.UnprocessedKeys[tableName]; ok {
		unfetchedKeys, err = getUnfetchedKeys(result.UnprocessedKeys[tableName])
		if err != nil {
			return nil, nil, fmt.Errorf("unable to fetch some keys: [%+v]. Error: [%s]", result.UnprocessedKeys, err)
		}
	}

	return states, unfetchedKeys, nil
}

// PurgeState deletes the state of a task
func (b *Backend) PurgeState(taskUUID string) error {
	input := &dynamodb.DeleteItemInput{
		Key: map[string]types.AttributeValue{
			"TaskUUID": &types.AttributeValueMemberS{
				Value: taskUUID,
			},
		},
		TableName: aws.String(b.cnf.DynamoDB.TaskStatesTable),
	}
	_, err := b.client.DeleteItem(context.TODO(), input)

	if err != nil {
		return err
	}
	return nil
}

// PurgeGroupMeta deletes the metadata of a group
func (b *Backend) PurgeGroupMeta(groupUUID string) error {
	input := &dynamodb.DeleteItemInput{
		Key: map[string]types.AttributeValue{
			"GroupUUID": &types.AttributeValueMemberS{
				Value: groupUUID,
			},
		},
		TableName: aws.String(b.cnf.DynamoDB.GroupMetasTable),
	}
	_, err := b.client.DeleteItem(context.TODO(), input)

	if err != nil {
		return err
	}
	return nil
}

func (b *Backend) getGroupMeta(groupUUID string) (*tasks.GroupMeta, error) {
	result, err := b.client.GetItem(context.TODO(), &dynamodb.GetItemInput{
		TableName: aws.String(b.cnf.DynamoDB.GroupMetasTable),
		Key: map[string]types.AttributeValue{
			"GroupUUID": &types.AttributeValueMemberS{
				Value: groupUUID,
			},
		},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		log.Error("Failed to get a group", "group_uuid", groupUUID, "error", err)
		return nil, err
	}
	item, err := b.unmarshalGroupMetaGetItemResult(result)
	if err != nil {
		log.Error("Failed to unmarshal a group", "group_uuid", groupUUID, "error", err)
		return nil, err
	}
	return item, nil
}

func (b *Backend) setTaskState(taskState *tasks.TaskState) error {
	expAttributeNames := map[string]string{
		"#S": "State",
	}
	expAttributeValues := map[string]types.AttributeValue{
		":s": &types.AttributeValueMemberS{
			Value: taskState.State,
		},
	}
	keyAttributeValues := map[string]types.AttributeValue{
		"TaskUUID": &types.AttributeValueMemberS{
			Value: taskState.TaskUUID,
		},
	}
	exp := "SET #S = :s"
	if !taskState.CreatedAt.IsZero() {
		expAttributeNames["#C"] = "CreatedAt"
		expAttributeValues[":c"] = &types.AttributeValueMemberS{
			Value: taskState.CreatedAt.String(),
		}
		exp += ", #C = :c"
	}
	if taskState.TTL > 0 {
		expAttributeNames["#T"] = "TTL"
		expAttributeValues[":t"] = &types.AttributeValueMemberN{
			Value: fmt.Sprintf("%d", taskState.TTL),
		}
		exp += ", #T = :t"
	}
	if len(taskState.Results) != 0 {
		expAttributeNames["#R"] = "Results"
		var results []types.AttributeValue
		for _, r := range taskState.Results {
			value, err := encodeResultValue(r)
			if err != nil {
				return err
			}
			avMap := map[string]types.AttributeValue{
				"Type": &types.AttributeValueMemberS{
					Value: r.Type,
				},
				"Value": &types.AttributeValueMemberS{
					Value: value,
				},
			}
			rs := &types.AttributeValueMemberM{
				Value: avMap,
			}
			results = append(results, rs)
		}
		expAttributeValues[":r"] = &types.AttributeValueMemberL{
			Value: results,
		}
		exp += ", #R = :r"
	}
	input := &dynamodb.UpdateItemInput{
		ExpressionAttributeNames:  expAttributeNames,
		ExpressionAttributeValues: expAttributeValues,
		Key:                       keyAttributeValues,
		ReturnValues:              types.ReturnValueUpdatedNew,
		TableName:                 aws.String(b.cnf.DynamoDB.TaskStatesTable),
		UpdateExpression:          aws.String(exp),
	}

	_, err := b.client.UpdateItem(context.TODO(), input)

	if err != nil {
		return err
	}
	return nil
}

func (b *Backend) initTaskState(taskState *tasks.TaskState) error {
	av, err := attributevalue.MarshalMap(taskState)
	input := &dynamodb.PutItemInput{
		Item:      av,
		TableName: aws.String(b.cnf.DynamoDB.TaskStatesTable),
	}
	if err != nil {
		return err
	}
	_, err = b.client.PutItem(context.TODO(), input)

	if err != nil {
		return err
	}
	return nil
}

func (b *Backend) updateToFailureStateWithError(taskState *tasks.TaskState) error {
	input := &dynamodb.UpdateItemInput{
		ExpressionAttributeNames: map[string]string{
			"#S": "State",
			"#E": "Error",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": &types.AttributeValueMemberS{
				Value: taskState.State,
			},
			":e": &types.AttributeValueMemberS{
				Value: taskState.Error,
			},
		},
		Key: map[string]types.AttributeValue{
			"TaskUUID": &types.AttributeValueMemberS{
				Value: taskState.TaskUUID,
			},
		},
		ReturnValues:     types.ReturnValueUpdatedNew,
		TableName:        aws.String(b.cnf.DynamoDB.TaskStatesTable),
		UpdateExpression: aws.String("SET #S = :s, #E = :e"),
	}

	if taskState.TTL > 0 {
		input.ExpressionAttributeNames["#T"] = "TTL"
		input.ExpressionAttributeValues[":t"] = &types.AttributeValueMemberN{
			Value: fmt.Sprintf("%d", taskState.TTL),
		}
		input.UpdateExpression = aws.String(*input.UpdateExpression + ", #T = :t")
	}

	_, err := b.client.UpdateItem(context.TODO(), input)

	if err != nil {
		return err
	}
	return nil
}

func (b *Backend) unmarshalGroupMetaGetItemResult(result *dynamodb.GetItemOutput) (*tasks.GroupMeta, error) {
	if result == nil {
		err := errors.New("task state is nil")
		log.Error("Failed to unmarshal an item", "error", err)
		return nil, err
	}
	item := tasks.GroupMeta{}
	err := attributevalue.UnmarshalMap(result.Item, &item)
	if err != nil {
		log.Error("Failed to unmarshal an item", "error", err)
		return nil, err
	}
	return &item, err
}

func (b *Backend) unmarshalTaskStateGetItemResult(result *dynamodb.GetItemOutput) (*tasks.TaskState, error) {
	if result == nil {
		err := errors.New("task state is nil")
		log.Error("Failed to unmarshal an item", "error", err)
		return nil, err
	}
	state := tasks.TaskState{}
	err := attributevalue.UnmarshalMap(result.Item, &state)
	if err != nil {
		log.Error("Failed to unmarshal an item", "error", err)
		return nil, err
	}
	decodeResultValues(&state)
	return &state, nil
}

// encodeResultValue returns the value of a result as a string, which is how they are stored
func encodeResultValue(result *tasks.TaskResult) (string, error) {
	if !strings.HasPrefix(result.Type, "[]") {
		return fmt.Sprintf("%v", result.Value), nil
	}

	encoded, err := json.Marshal(result.Value)
	return string(encoded), err
}

// decodeResultValues converts values of results from strings, see encodeResultValue. Values
// which cannot be converted are left as they are.
func decodeResultValues(taskState *tasks.TaskState) {
	for _, result := range taskState.Results {
		value, ok := result.Value.(string)
		if !ok || result.Type == "string" {
			continue
		}

		var decoded any
		decoder := json.NewDecoder(strings.NewReader(value))
		decoder.UseNumber()
		if err := decoder.Decode(&decoded); err != nil {
			log.Warn("Failed to decode a result", "task_uuid", taskState.TaskUUID, "error", err)
			continue
		}
		result.Value = decoded
	}
}

func (b *Backend) checkRequiredTablesIfExist() error {
	var (
		taskTableName  = b.cnf.DynamoDB.TaskStatesTable
		groupTableName = b.cnf.DynamoDB.GroupMetasTable
		tableNames     []string
		startFromTable *string
	)
	for {
		result, err := b.client.ListTables(context.TODO(), &dynamodb.ListTablesInput{
			ExclusiveStartTableName: startFromTable,
		})
		if err != nil {
			return err
		}
		tableNames = append(tableNames, result.TableNames...)
		if result.LastEvaluatedTableName == nil {
			break
		}
		startFromTable = result.LastEvaluatedTableName
	}

	if !b.tableExists(taskTableName, tableNames) {
		return errors.New("task table doesn't exist")
	}
	if !b.tableExists(groupTableName, tableNames) {
		return errors.New("group table doesn't exist")
	}
	return nil
}

func (b *Backend) tableExists(tableName string, tableNames []string) bool {
	for _, t := range tableNames {
		if tableName == t {
			return true
		}
	}
	return false
}

func (b *Backend) getExpirationTime() int64 {
	expiresIn := b.GetConfig().ResultsExpireIn
	if expiresIn == 0 {
		// expire results after 1 hour by default
		expiresIn = config.DefaultResultsExpireIn
	}
	return time.Now().Add(time.Second * time.Duration(expiresIn)).Unix()
}

// getUnfetchedKeys returns keys that were not fetched in a batch request.
func getUnfetchedKeys(unprocessed types.KeysAndAttributes) ([]string, error) {
	states := []*tasks.TaskState{}
	var taskIDs []string
	if err := attributevalue.UnmarshalListOfMaps(unprocessed.Keys, &states); err != nil {
		return nil, fmt.Errorf("Got error when unmarshal map. Error: %v", err)
	}
	for _, s := range states {
		taskIDs = append(taskIDs, s.TaskUUID)
	}
	return taskIDs, nil
}

// chunkTasks chunks the list of strings into multiple smaller lists of specified size.
func chunkTasks(array []string, chunkSize int) [][]string {
	var result [][]string
	for len(array) > 0 {
		sz := min(len(array), chunkSize)
		chunk := array[:sz]
		array = array[sz:]
		result = append(result, chunk)
	}
	return result
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
