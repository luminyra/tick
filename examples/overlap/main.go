// Command overlap shows how Skip handles the next tick while a job is busy.
package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/luminyra/tick"
)

func main() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	// region: overlap
	finish := make(chan struct{})
	var once sync.Once
	sched := tick.Scheduler{
		Observe: func(e tick.Event) {
			switch e.Outcome {
			case tick.Overlapped:
				once.Do(func() {
					fmt.Println("previous export still running, skipped this tick")
					close(finish)
				})
			case tick.Succeeded:
				stop()
			}
		},
	}
	sched.Add(tick.Job{
		Name:     "export",
		Schedule: tick.Every(20 * time.Millisecond),
		Overlap:  tick.Skip,
		Run: func(ctx context.Context) error {
			select {
			case <-finish:
				fmt.Println("export finished")
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	if err := sched.Run(ctx); err != nil {
		log.Fatal(err)
	}
	// endregion
}
