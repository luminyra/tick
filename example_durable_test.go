package tick_test

import (
	"context"
	"fmt"
	"time"

	"github.com/luminyra/tick"
)

func ExampleScheduler_Save() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	// Use github.com/luminyra/tick/postgres to keep entries across restarts.
	sched := tick.Scheduler{Store: &tick.MemoryStore{}}
	sched.Handle("reminder", tick.Handler{Run: func(_ context.Context, f tick.Firing) error {
		fmt.Printf("remind %s: %s\n", f.Entry.Namespace, f.Entry.Payload)
		stop()
		return nil
	}})
	if err := sched.Start(ctx); err != nil {
		panic(err)
	}
	at := time.Now().Add(50 * time.Millisecond)
	_, err := sched.Save(ctx, tick.Entry{
		ID:        "reminder-42",
		Namespace: "user-7",
		Handler:   "reminder",
		Spec:      "@once " + at.Format(time.RFC3339Nano),
		Payload:   []byte("water the plants"),
	})
	if err != nil {
		panic(err)
	}
	<-ctx.Done()
	if err := sched.Shutdown(context.Background()); err != nil {
		panic(err)
	}
	// Output: remind user-7: water the plants
}

func ExampleParseSchedule() {
	singapore, err := time.LoadLocation("Asia/Singapore")
	if err != nil {
		panic(err)
	}
	rule, err := tick.ParseSchedule("0 9 * * MON-FRI; 30 16 * * MON-FRI")
	if err != nil {
		panic(err)
	}
	at := time.Date(2026, time.December, 4, 12, 0, 0, 0, singapore) // A Friday.
	for range 3 {
		at = tick.In(singapore, rule).Next(at)
		fmt.Println(at.Format("Mon 15:04"))
	}
	// Output:
	// Fri 16:30
	// Mon 09:00
	// Mon 16:30
}

func ExampleJob_durable() {
	store := &tick.MemoryStore{}
	// A previous process last ran the hourly report three hours ago.
	last := time.Now().Truncate(time.Hour).Add(-3 * time.Hour)
	if _, err := store.RecordFired(context.Background(), "report", last); err != nil {
		panic(err)
	}
	done := make(chan struct{})
	runs := 0
	sched := tick.Scheduler{Store: store}
	sched.Add(tick.Job{
		Name:     "report",
		Schedule: tick.Every(time.Hour),
		Durable:  true,
		CatchUp:  tick.CatchUp{Missed: tick.FireEach},
		Run: func(ctx context.Context) error {
			at, _ := tick.Scheduled(ctx)
			fmt.Printf("report for %s ago\n", time.Since(at).Truncate(time.Hour))
			if runs++; runs == 3 {
				close(done)
			}
			return nil
		},
	})
	if err := sched.Start(context.Background()); err != nil {
		panic(err)
	}
	<-done
	_ = sched.Close()
	// Output:
	// report for 2h0m0s ago
	// report for 1h0m0s ago
	// report for 0s ago
}
