// Command withsrv registers a scheduler as a service endpoint and stops the
// service when the product catalog refresh completes.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/luminyra/srv"
	"github.com/luminyra/tick"
)

func catalogRefresh(stop func()) tick.Job {
	return tick.Job{
		Name:     "refresh-catalog",
		Schedule: tick.Every(50 * time.Millisecond),
		Run: func(context.Context) error {
			fmt.Println("product catalog refreshed")
			stop()
			return nil
		},
	}
}

func main() {
	ctx, stop := srv.SignalContext(context.Background())
	defer stop()

	app, err := srv.New(srv.Config{})
	if err != nil {
		log.Fatal(err)
	}
	var sched tick.Scheduler
	sched.Add(catalogRefresh(app.Stop))
	app.Add(srv.Serve("jobs", &sched))
	if err := app.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
