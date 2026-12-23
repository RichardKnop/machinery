package config

import (
	"fmt"
	"os"
	"time"

	"github.com/RichardKnop/machinery/v2/log"
	"gopkg.in/yaml.v2"
)

// NewFromYaml creates a config object from YAML file.
//
// keepReloading loads the file again every 10 seconds. It is deprecated and should be false, as it
// changes the config while it is being used, and discards settings which are not in the file.
// Restart the application to change its config instead.
func NewFromYaml(cnfPath string, keepReloading bool) (*Config, error) {
	cnf, err := fromFile(cnfPath)
	if err != nil {
		return nil, err
	}

	log.Info("Successfully loaded config from a file", "path", cnfPath)

	if keepReloading {
		log.Warn("Reloading the config is deprecated, as it is not safe while the config is being used", "path", cnfPath)

		// Open a goroutine to watch remote changes forever
		go func() {
			for {
				// Delay after each request
				time.Sleep(reloadDelay)

				// Attempt to reload the config
				newCnf, newErr := fromFile(cnfPath)
				if newErr != nil {
					log.Warn("Failed to reload config from a file", "path", cnfPath, "error", newErr)
					continue
				}

				*cnf = *newCnf
			}
		}()
	}

	return cnf, nil
}

// ReadFromFile reads data from a file
func ReadFromFile(cnfPath string) ([]byte, error) {
	data, err := os.ReadFile(cnfPath)
	if err != nil {
		return nil, fmt.Errorf("Read from file error: %w", err)
	}

	return data, nil
}

func fromFile(cnfPath string) (*Config, error) {
	loadedCnf, cnf := new(Config), newDefaultConfig()

	data, err := ReadFromFile(cnfPath)
	if err != nil {
		return nil, err
	}

	if err := yaml.Unmarshal(data, cnf); err != nil {
		return nil, fmt.Errorf("Unmarshal YAML error: %s", err)
	}
	if err := yaml.Unmarshal(data, loadedCnf); err != nil {
		return nil, fmt.Errorf("Unmarshal YAML error: %s", err)
	}
	if loadedCnf.AMQP == nil {
		cnf.AMQP = nil
	}

	return cnf, nil
}
