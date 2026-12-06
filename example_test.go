package tick_test

import (
	"context"
	"fmt"
	"time"

	"github.com/luminyra/tick"
)

func Example() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	var sched tick.Scheduler
	sched.Add(tick.Job{
		Name:     "refresh",
		Schedule: tick.Every(10 * time.Millisecond),
		Run: func(context.Context) error {
			stop() // The first refresh ends this example.
			return nil
		},
	})
	if err := sched.Run(ctx); err != nil {
		panic(err)
	}
	fmt.Println("scheduler drained")
	// Output: scheduler drained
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
