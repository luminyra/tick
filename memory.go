package tick

import (
	"context"
	"errors"
	"sync"
	"time"
)

// MemoryClaimer is a [Claimer] and [Holder] that keeps its claims and leases
// in memory. It arbitrates between Schedulers in one process, which makes it
// suitable for tests and single-process deployments; replicas in separate
// processes need a shared store. The zero value is ready to use. Expiries
// are checked against the local clock.
type MemoryClaimer struct {
	mu     sync.Mutex
	claims map[string]time.Time // key to expiry
	leases map[string]*lease    // job to lease
}

type lease struct{ expires time.Time }

// errClaimExpired reports a claim requested at or after its expiry.
var errClaimExpired = errors.New("tick: claim window has closed")

// Claim implements [Claimer].
func (c *MemoryClaimer) Claim(_ context.Context, key string, expires time.Time) (bool, error) {
	now := time.Now()
	if !now.Before(expires) {
		return false, errClaimExpired
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, at := range c.claims {
		if !now.Before(at) {
			delete(c.claims, k)
		}
	}
	if _, held := c.claims[key]; held {
		return false, nil
	}
	if c.claims == nil {
		c.claims = make(map[string]time.Time)
	}
	c.claims[key] = expires
	return true, nil
}

// Hold implements [Holder]. Releasing a lease that has already lapsed, and
// may since have been taken by another holder, does nothing.
func (c *MemoryClaimer) Hold(_ context.Context, job string, expires time.Time) (func(context.Context) error, bool, error) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if l, held := c.leases[job]; held && now.Before(l.expires) {
		return nil, false, nil
	}
	if c.leases == nil {
		c.leases = make(map[string]*lease)
	}
	l := &lease{expires: expires}
	c.leases[job] = l
	return func(context.Context) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.leases[job] == l {
			delete(c.leases, job)
		}
		return nil
	}, true, nil
}
