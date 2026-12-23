// Package pool limits how many tasks workers run at the same time
package pool

import "sync"

// Pools has a pool of execution slots for each worker. Consuming is restarted after an error
// while tasks are still running, so their slots have to be kept, or there would be too many tasks.
type Pools struct {
	mu    sync.Mutex
	pools map[any]chan struct{}
}

// Get returns the pool of a worker, which has to be a pointer. A slot is taken by receiving from
// it, and returned by sending to it.
func (p *Pools) Get(worker any, concurrency int) chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()

	if pool, ok := p.pools[worker]; ok && cap(pool) == concurrency {
		return pool
	}

	pool := make(chan struct{}, concurrency)
	for range concurrency {
		pool <- struct{}{}
	}
	if p.pools == nil {
		p.pools = make(map[any]chan struct{})
	}
	p.pools[worker] = pool
	return pool
}
