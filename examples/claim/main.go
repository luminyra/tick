// Command claim runs two schedulers against the same in-memory claim store.
// A deployment would use a shared store with an atomic insert and expiry.
package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/luminyra/tick"
)

// region: claim
type claims struct {
	mu      sync.Mutex
	expires map[string]time.Time
}

func (c *claims) Claim(_ context.Context, key string, expires time.Time) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if !now.Before(expires) {
		return false, fmt.Errorf("claim window expired at %s", expires)
	}
	for k, until := range c.expires {
		if !until.After(now) {
			delete(c.expires, k)
		}
	}
	if _, ok := c.expires[key]; ok {
		return false, nil
	}
	c.expires[key] = expires
	return true, nil
}

// endregion

func main() {
	ctx := context.Background()
	store := &claims{expires: make(map[string]time.Time)}
	// Both replicas use the same wall-clock schedule.
	rule := tick.MustParse("* * * * * *")
	ran := make(chan struct{})
	markRun := sync.OnceFunc(func() { close(ran) })
	skipped := make(chan string, 1)
	for _, replica := range []string{"east", "west"} {
		sched := &tick.Scheduler{
			Claimer: store,
			Observe: func(e tick.Event) {
				if e.Outcome == tick.ClaimedElsewhere {
					select {
					case skipped <- replica:
					default: // The example needs only the first skip.
					}
				}
			},
		}
		sched.Add(tick.Job{
			Name:     "billing",
			Schedule: rule,
			Run: func(context.Context) error {
				fmt.Println(replica, "ran billing")
				markRun()
				return nil
			},
		})
		if err := sched.Start(ctx); err != nil {
			log.Fatal(err)
		}
		defer sched.Close()
	}
	<-ran
	fmt.Println(<-skipped, "skipped the claimed run")
}
