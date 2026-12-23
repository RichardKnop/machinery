package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"
)

// testAllSQS runs all tests, allowing for delays in SQS having a resolution of one
// second. The broker rounds them down, so tasks can run up to a second early.
func testAllSQS(server Server, t *testing.T) {
	testAllExceptDelay(server, t)
	testDelay(server, t, 2*time.Second, time.Second)
}

// setupSQS creates the queue and returns a broker URL and configuration for it.
func setupSQS(t *testing.T, queue string) (string, *config.SQSConfig) {
	t.Helper()

	endpoint := testenv.SQS(t)
	client := sqs.New(sqs.Options{
		BaseEndpoint: aws.String(endpoint),
		Region:       "us-west-2",
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
	})

	if _, err := client.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: aws.String(queue)}); err != nil {
		t.Fatal(err)
	}

	return endpoint + "/000000000000", &config.SQSConfig{Client: client, WaitTimeSeconds: 1}
}
