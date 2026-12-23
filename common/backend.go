package common

import (
	"github.com/RichardKnop/machinery/v2/config"
)

// Backend represents a base backend structure
type Backend struct {
	cnf *config.Config
}

// NewBackend creates new Backend instance
func NewBackend(cnf *config.Config) Backend {
	return Backend{cnf: cnf}
}

// GetConfig returns config
func (b *Backend) GetConfig() *config.Config {
	return b.cnf
}

// IsAMQP returns whether results have to be purged after reading them. It is false unless a backend
// overrides it.
func (b *Backend) IsAMQP() bool {
	return false
}
