package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RichardKnop/machinery/v2/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var configYAMLData = `---
broker: broker
default_queue: default_queue
result_backend: result_backend
results_expire_in: 123456
amqp:
  binding_key: binding_key
  exchange: exchange
  exchange_type: exchange_type
  prefetch_count: 123
  queue_declare_args:
    x-max-priority: 10
  queue_binding_args:
    image-type: png
    x-match: any
sqs:
  receive_wait_time_seconds: 123
  receive_visibility_timeout: 456
redis:
  max_idle: 12
  max_active: 123
  max_idle_timeout: 456
  wait: false
  read_timeout: 17
  write_timeout: 19
  connect_timeout: 21
  normal_tasks_poll_period: 1001
  delayed_tasks_poll_period: 23
  delayed_tasks_key: delayed_tasks_key
  master_name: master_name
no_unix_signals: true
dynamodb:
  task_states_table: task_states_table
  group_metas_table: group_metas_table
`

func TestReadFromFile(t *testing.T) {
	t.Parallel()

	data, err := config.ReadFromFile("testconfig.yml")
	if err != nil {
		t.Fatal(err)
	}

	assert.Equal(t, configYAMLData, string(data))
}

func TestNewFromYaml(t *testing.T) {
	t.Parallel()

	cnf, err := config.NewFromYaml("testconfig.yml", false)
	if err != nil {
		t.Fatal(err)
	}

	assert.Equal(t, "broker", cnf.Broker)
	assert.Equal(t, "default_queue", cnf.DefaultQueue)
	assert.Equal(t, "result_backend", cnf.ResultBackend)
	assert.Equal(t, 123456, cnf.ResultsExpireIn)

	assert.Equal(t, "exchange", cnf.AMQP.Exchange)
	assert.Equal(t, "exchange_type", cnf.AMQP.ExchangeType)
	assert.Equal(t, "binding_key", cnf.AMQP.BindingKey)
	assert.Equal(t, 10, cnf.AMQP.QueueDeclareArgs["x-max-priority"])
	assert.Equal(t, "any", cnf.AMQP.QueueBindingArgs["x-match"])
	assert.Equal(t, "png", cnf.AMQP.QueueBindingArgs["image-type"])
	assert.Equal(t, 123, cnf.AMQP.PrefetchCount)

	assert.Equal(t, 123, cnf.SQS.WaitTimeSeconds)
	assert.Equal(t, 456, *cnf.SQS.VisibilityTimeout)

	assert.Equal(t, 12, cnf.Redis.MaxIdle)
	assert.Equal(t, 123, cnf.Redis.MaxActive)
	assert.Equal(t, 456, cnf.Redis.IdleTimeout)
	assert.Equal(t, false, cnf.Redis.Wait)
	assert.Equal(t, 17, cnf.Redis.ReadTimeout)
	assert.Equal(t, 19, cnf.Redis.WriteTimeout)
	assert.Equal(t, 21, cnf.Redis.ConnectTimeout)
	assert.Equal(t, 1001, cnf.Redis.NormalTasksPollPeriod)
	assert.Equal(t, 23, cnf.Redis.DelayedTasksPollPeriod)
	assert.Equal(t, "delayed_tasks_key", cnf.Redis.DelayedTasksKey)
	assert.Equal(t, "master_name", cnf.Redis.MasterName)

	assert.Equal(t, true, cnf.NoUnixSignals)

	assert.Equal(t, "task_states_table", cnf.DynamoDB.TaskStatesTable)
	assert.Equal(t, "group_metas_table", cnf.DynamoDB.GroupMetasTable)
}

func TestConfigsAreIndependent(t *testing.T) {
	t.Parallel()

	first, err := config.NewFromYaml("testconfig.yml", false)
	require.NoError(t, err)
	second, err := config.NewFromYaml("testconfig.yml", false)
	require.NoError(t, err)

	first.AMQP.Exchange = "changed"
	first.AMQP.QueueBindingArgs["x-match"] = "changed"
	first.Redis.MaxIdle = 1
	first.DynamoDB.TaskStatesTable = "changed"

	assert.Equal(t, "exchange", second.AMQP.Exchange)
	assert.Equal(t, "any", second.AMQP.QueueBindingArgs["x-match"])
	assert.Equal(t, 12, second.Redis.MaxIdle)
	assert.Equal(t, "task_states_table", second.DynamoDB.TaskStatesTable)
}

func TestNewFromLargeYaml(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "config.yml")
	content := "broker: broker\n# " + strings.Repeat("x", 10_000) + "\ndefault_queue: last_setting\n"
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))

	cnf, err := config.NewFromYaml(path, false)
	require.NoError(t, err)
	assert.Equal(t, "last_setting", cnf.DefaultQueue)
}

func TestNewFromYamlErrors(t *testing.T) {
	t.Parallel()

	_, err := config.NewFromYaml(filepath.Join(t.TempDir(), "missing.yml"), false)
	assert.ErrorIs(t, err, os.ErrNotExist)

	for name, content := range map[string]string{
		"not YAML":   "broker: [",
		"wrong type": "results_expire_in: text",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "config.yml")
			require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
			_, err := config.NewFromYaml(path, false)
			assert.ErrorContains(t, err, "Unmarshal YAML error")
		})
	}
}

func TestNewFromYamlWithoutAMQP(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "config.yml")
	require.NoError(t, os.WriteFile(path, []byte("broker: redis://localhost\n"), 0o600))
	cnf, err := config.NewFromYaml(path, false)
	require.NoError(t, err)
	assert.Equal(t, "redis://localhost", cnf.Broker)
	assert.Nil(t, cnf.AMQP)
	assert.NotEmpty(t, cnf.DefaultQueue, "Defaults are used for missing settings")
}
