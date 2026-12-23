package config

import (
	"os"

	"github.com/kelseyhightower/envconfig"

	"github.com/RichardKnop/machinery/v2/log"
)

// oldSeparatorVariable is a misspelled name, which still works
const oldSeparatorVariable = "MULTIPLE_BROKEN_SEPARATOR"

// NewFromEnvironment creates a config object from environment variables
func NewFromEnvironment() (*Config, error) {
	cnf, err := fromEnvironment()
	if err != nil {
		return nil, err
	}

	log.Info("Successfully loaded config from the environment")

	return cnf, nil
}

func fromEnvironment() (*Config, error) {
	loadedCnf, cnf := new(Config), newDefaultConfig()

	if err := envconfig.Process("", cnf); err != nil {
		return nil, err
	}
	if err := envconfig.Process("", loadedCnf); err != nil {
		return nil, err
	}

	if cnf.MultipleBrokerSeparator == "" {
		if separator := os.Getenv(oldSeparatorVariable); separator != "" {
			log.Warn("This environment variable is deprecated, use MULTIPLE_BROKER_SEPARATOR", "name", oldSeparatorVariable)
			cnf.MultipleBrokerSeparator = separator
		}
	}

	if loadedCnf.AMQP == nil {
		cnf.AMQP = nil
	}

	return cnf, nil
}
