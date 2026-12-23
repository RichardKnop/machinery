package integration_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	dynamodbbackend "github.com/RichardKnop/machinery/v2/backends/dynamodb"
)

// setupDynamoDB creates the tables
func setupDynamoDB(t *testing.T) *config.DynamoDBConfig {
	t.Helper()

	client := dynamodb.New(dynamodb.Options{
		BaseEndpoint: aws.String(testenv.DynamoDB(t)),
		Region:       "us-west-2",
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
	})
	cnf := &config.DynamoDBConfig{Client: client, TaskStatesTable: "task_states", GroupMetasTable: "group_metas"}

	for table, key := range map[string]string{cnf.TaskStatesTable: "TaskUUID", cnf.GroupMetasTable: "GroupUUID"} {
		_, err := client.CreateTable(context.Background(), &dynamodb.CreateTableInput{
			TableName:            aws.String(table),
			BillingMode:          types.BillingModePayPerRequest,
			AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String(key), AttributeType: types.ScalarAttributeTypeS}},
			KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String(key), KeyType: types.KeyTypeHash}},
		})
		var exists *types.ResourceInUseException
		if err != nil && !errors.As(err, &exists) {
			t.Fatal(err)
		}
	}

	return cnf
}

func TestDynamoDBResultTypes(t *testing.T) {
	backend, err := dynamodbbackend.New(&config.Config{ResultsExpireIn: 3600, DynamoDB: setupDynamoDB(t)})
	require.NoError(t, err)

	expected := []interface{}{
		int64(-9007199254740993), uint64(18446744073709551615), 1234567.5, true, "1", "", "[1 2]",
		[]int64{1, 2}, []float64{0.5}, []bool{true, false}, []string{"a b", "c"}, []byte("bytes"), []int64{},
	}
	var results []*tasks.TaskResult
	for _, value := range expected {
		results = append(results, &tasks.TaskResult{Type: reflect.TypeOf(value).String(), Value: value})
	}

	signature := &tasks.Signature{UUID: "testResultTypes", GroupUUID: "testResultTypesGroup"}
	require.NoError(t, backend.InitGroup(signature.GroupUUID, []string{signature.UUID}))
	require.NoError(t, backend.SetStatePending(signature))
	require.NoError(t, backend.SetStateSuccess(signature, results))

	state, err := backend.GetState(signature.UUID)
	require.NoError(t, err)
	groupStates, err := backend.GroupTaskStates(signature.GroupUUID, 1)
	require.NoError(t, err)
	require.Len(t, groupStates, 1)

	for _, s := range []*tasks.TaskState{state, groupStates[0]} {
		values, err := tasks.ReflectTaskResults(s.Results)
		require.NoError(t, err)
		require.Len(t, values, len(expected))
		for i := range expected {
			assert.Equal(t, expected[i], values[i].Interface())
		}
	}
}
