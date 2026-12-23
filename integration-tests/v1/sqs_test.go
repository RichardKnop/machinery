package integration_test

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/sqs"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v1/config"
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

	// The broker factory only accepts AWS URLs unless this is set.
	t.Setenv("DISABLE_STRICT_SQS_CHECK", "true")

	endpoint := testenv.SQS(t)
	sess, err := session.NewSession(&aws.Config{
		Endpoint:    aws.String(endpoint),
		Region:      aws.String("us-west-2"),
		Credentials: credentials.NewStaticCredentials("test", "test", ""),
	})
	if err != nil {
		t.Fatal(err)
	}

	client := sqs.New(sess)
	if _, err := client.CreateQueue(&sqs.CreateQueueInput{QueueName: aws.String(queue)}); err != nil {
		t.Fatal(err)
	}

	return endpoint + "/000000000000", &config.SQSConfig{Client: client, WaitTimeSeconds: 1}
}
