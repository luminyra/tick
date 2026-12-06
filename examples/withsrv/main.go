// Command withsrv registers a scheduler as a service endpoint and stops the
// service when the catalog refresh completes.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/luminyra/srv"
	"github.com/luminyra/tick"
)

func main() {
	ctx, stop := srv.SignalContext(context.Background())
	defer stop()

	// region: withsrv
	app := srv.New(srv.Config{})
	var sched tick.Scheduler
	sched.Add(tick.Job{
		Name:     "refresh-catalog",
		Schedule: tick.Every(50 * time.Millisecond),
		Run: func(context.Context) error {
			fmt.Println("catalog refreshed")
			app.Stop()
			return nil
		},
	})
	app.Add(srv.Serve("jobs", &sched))
	if err := app.Run(ctx); err != nil {
		log.Fatal(err)
	}
	// endregion
}
