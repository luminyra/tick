package postgres_test

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/tick"
	"github.com/luminyra/tick/postgres"
	_ "modernc.org/sqlite"
)

func ExampleNew() {
	ctx := context.Background()
	// In production, open PostgreSQL with cask.Open("pgx", ...) and cask.Postgres.
	pool, err := sql.Open("sqlite", "file:example?mode=memory&cache=shared")
	if err != nil {
		panic(err)
	}
	defer pool.Close()
	db, err := cask.New(pool, cask.Config{Dialect: cask.SQLite})
	if err != nil {
		panic(err)
	}
	store, err := postgres.New(db, postgres.Config{})
	if err != nil {
		panic(err)
	}
	for _, stmt := range store.Schema() {
		if _, err := db.Exec(ctx, stmt); err != nil {
			panic(err)
		}
	}

	sched := tick.Scheduler{Store: store}
	entry, err := sched.Save(ctx, tick.Entry{
		ID:       "standup-team-3",
		Handler:  "standup",
		Spec:     "30 9 * * MON-FRI",
		Location: "Asia/Singapore",
		CatchUp:  tick.CatchUp{Missed: tick.FireOnce, Within: 6 * time.Hour},
	})
	if err != nil {
		panic(err)
	}
	stored, err := store.Entry(ctx, entry.ID)
	if err != nil {
		panic(err)
	}
	fmt.Println(stored.Spec, stored.NextRun.Equal(entry.NextRun))
	// Output: 30 9 * * MON-FRI true
}
