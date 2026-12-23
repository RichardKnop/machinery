package integration_test

import (
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v1"
	"github.com/RichardKnop/machinery/v1/config"
)

func TestSQSMongodb(t *testing.T) {
	sqsURL, sqsConfig := setupSQS(t, "test_queue")
	mongodbURL := testenv.MongoDB(t)

	// SQS broker, MongoDB result backend
	server := testSetup(&config.Config{
		Broker:          sqsURL,
		DefaultQueue:    "test_queue",
		ResultsExpireIn: 30,
		ResultBackend:   mongodbURL,
		Lock:            "eager",
		SQS:             sqsConfig,
	})
	worker := server.(*machinery.Server).NewWorker("test_worker", 10) // the SQS broker does not support unlimited concurrency (0)
	defer worker.Quit()
	go worker.Launch()
	testAllSQS(server, t)
}
