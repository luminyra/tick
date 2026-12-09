package tick_test

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/luminyra/tick"
)

func Example() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	var sched tick.Scheduler
	var scans int
	sched.Add(tick.Job{
		Name:     "inventory",
		Schedule: tick.Every(20 * time.Millisecond),
		Run: func(context.Context) error {
			scans++
			fmt.Println("inventory scan", scans)
			if scans == 3 {
				stop()
			}
			return nil
		},
	})
	if err := sched.Run(ctx); err != nil {
		panic(err)
	}
	fmt.Println("scheduler drained")
	// Output:
	// inventory scan 1
	// inventory scan 2
	// inventory scan 3
	// scheduler drained
}

func ExampleParse() {
	rule, err := tick.Parse("0 9 * * MON-FRI")
	if err != nil {
		panic(err)
	}
	friday := time.Date(2026, time.December, 4, 12, 0, 0, 0, time.UTC)
	fmt.Println(rule.Next(friday).Format(time.RFC3339))
	// Output: 2026-12-07T09:00:00Z
}

func ExampleOnce() {
	at := time.Date(2026, time.December, 6, 12, 0, 0, 0, time.UTC)
	rule := tick.Once(at)
	fmt.Println(rule.Next(at.Add(-time.Second)).Format(time.RFC3339))
	fmt.Println(rule.Next(at).IsZero())
	// Output:
	// 2026-12-06T12:00:00Z
	// true
}

func ExampleIn() {
	sg := time.FixedZone("SGT", 8*60*60)
	monday := tick.In(sg, tick.Weekly(time.Monday, 9, 30))
	sunday := time.Date(2026, time.December, 6, 0, 0, 0, 0, time.UTC)
	fmt.Println(monday.Next(sunday).UTC().Format(time.RFC3339))
	// Output: 2026-12-07T01:30:00Z
}

func ExampleOverlap() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	finish := make(chan struct{})
	var once sync.Once
	sched := tick.Scheduler{
		Observe: func(e tick.Event) {
			switch e.Outcome {
			case tick.Overlapped:
				once.Do(func() {
					fmt.Println("order report still running, skipped this tick")
					close(finish)
				})
			case tick.Succeeded:
				stop()
			}
		},
	}
	sched.Add(tick.Job{
		Name:     "export-order-report",
		Schedule: tick.Every(20 * time.Millisecond),
		Overlap:  tick.Skip,
		Run: func(ctx context.Context) error {
			select {
			case <-finish:
				fmt.Println("order report exported")
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	if err := sched.Run(ctx); err != nil {
		panic(err)
	}
	// Output:
	// order report still running, skipped this tick
	// order report exported
}

// In a deployment, replicas share a store with atomic insertion and expiry.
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

func ExampleClaimer() {
	ctx := context.Background()
	store := &claims{expires: make(map[string]time.Time)}
	rule := tick.MustParse("* * * * * *") // both replicas use the same wall-clock schedule
	ran, skipped := make(chan struct{}), make(chan struct{})
	markRun := sync.OnceFunc(func() { close(ran) })
	markSkip := sync.OnceFunc(func() { close(skipped) })
	for range 2 {
		sched := &tick.Scheduler{
			Claimer: store,
			Observe: func(e tick.Event) {
				if e.Outcome == tick.ClaimedElsewhere {
					markSkip()
				}
			},
		}
		sched.Add(tick.Job{
			Name:     "settle-payments",
			Schedule: rule,
			Run: func(context.Context) error {
				markRun()
				return nil
			},
		})
		if err := sched.Start(ctx); err != nil {
			panic(err)
		}
		defer sched.Close()
	}

	<-ran
	<-skipped
	fmt.Println("one replica ran the payment job")
	fmt.Println("another replica skipped the claimed run")
	// Output:
	// one replica ran the payment job
	// another replica skipped the claimed run
}
