package integration_test

import (
	"testing"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2/config"

	mongobackend "github.com/RichardKnop/machinery/v2/backends/mongo"
	sqsbroker "github.com/RichardKnop/machinery/v2/brokers/sqs"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

func TestSQSMongodb(t *testing.T) {
	sqsURL, sqsConfig := setupSQS(t, "test_queue")
	mongodbURL := testenv.MongoDB(t)

	// SQS broker, MongoDB result backend
	cnf := &config.Config{
		Broker:          sqsURL,
		DefaultQueue:    "test_queue",
		ResultsExpireIn: 30,
		ResultBackend:   mongodbURL,
		SQS:             sqsConfig,
	}

	broker, err := sqsbroker.New(cnf)
	if err != nil {
		t.Fatal(err)
	}
	backend, err := mongobackend.New(cnf)
	if err != nil {
		t.Fatal(err)
	}
	lock := eagerlock.New()
	server := testSetup(cnf, broker, backend, lock)
	worker := server.NewWorker("test_worker", 10) // the SQS broker does not support unlimited concurrency (0)
	defer worker.Quit()
	go worker.Launch()
	testAllSQS(server, t)
}
