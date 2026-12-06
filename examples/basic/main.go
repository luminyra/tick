// Command basic runs an inventory job three times and drains the scheduler.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/luminyra/tick"
)

func main() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	// region: basic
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
		log.Fatal(err)
	}
	// endregion
}
