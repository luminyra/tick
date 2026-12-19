package main

import (
	"context"

	"github.com/luminyra/srv"
	"github.com/luminyra/tick"
)

func Example() {
	app, err := srv.New(srv.Config{})
	if err != nil {
		panic(err)
	}
	var sched tick.Scheduler
	// This job refreshes the product catalog once and then stops the service.
	sched.Add(catalogRefresh(app.Stop))
	app.Add(srv.Serve("jobs", &sched))
	if err := app.Run(context.Background()); err != nil {
		panic(err)
	}
	// Output: product catalog refreshed
}
