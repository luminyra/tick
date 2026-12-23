package postgres

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/tick"
	_ "modernc.org/sqlite"
)

func openSQLite(t *testing.T) (*sql.DB, *cask.DB) {
	t.Helper()
	dsn := "file:" + filepath.Join(t.TempDir(), "tick.sqlite") + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	pool, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	db, err := cask.New(pool, cask.Config{Dialect: cask.SQLite})
	if err != nil {
		t.Fatal(err)
	}
	return pool, db
}

func newStore(t *testing.T, db *cask.DB, cfg Config) *Store {
	t.Helper()
	store, err := New(db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range store.Schema() {
		if _, err := db.Exec(t.Context(), stmt); err != nil {
			t.Fatal(err)
		}
	}
	return store
}

func TestSQLiteContract(t *testing.T) {
	_, db := openSQLite(t)
	runContract(t, newStore(t, db, Config{}))
}

func TestSQLiteScheduling(t *testing.T) {
	_, db := openSQLite(t)
	runScheduling(t, newStore(t, db, Config{Table: "jobs"}))
}

func TestNew(t *testing.T) {
	_, db := openSQLite(t)
	if _, err := New(nil, Config{}); err == nil {
		t.Error("nil DB accepted")
	}
	mysql, err := cask.New(&sql.DB{}, cask.Config{Dialect: cask.MySQL(nil)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(mysql, Config{}); err == nil || !strings.Contains(err.Error(), "unsupported dialect") {
		t.Errorf("New(mysql) = %v", err)
	}
	for _, bad := range []string{"1tick", "tick-jobs", "a.b.c", ".tick", "tick.", "tick;drop", strings.Repeat("t", 44), "app." + strings.Repeat("t", 44)} {
		if _, err := New(db, Config{Table: bad}); err == nil {
			t.Errorf("table %q accepted", bad)
		}
	}
	store, err := New(db, Config{Table: "app.Tick_2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(db, Config{Table: "app." + strings.Repeat("t", 43)}); err != nil {
		t.Error(err)
	}
	schema := strings.Join(store.Schema(), "\n")
	for _, want := range []string{"app.Tick_2_schedules (", "INDEX IF NOT EXISTS Tick_2_schedules_due ON app.Tick_2_schedules", "app.Tick_2_runs"} {
		if !strings.Contains(schema, want) {
			t.Errorf("schema lacks %q:\n%s", want, schema)
		}
	}
}

func TestDatabaseErrors(t *testing.T) {
	pool, db := openSQLite(t)
	store := newStore(t, db, Config{})
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	now := time.Now()
	checks := map[string]error{}
	_, checks["Entry"] = store.Entry(ctx, "x")
	_, checks["Entries"] = store.Entries(ctx, "")
	_, checks["Save"] = store.Save(ctx, tick.Entry{ID: "x"}, tick.Mark{})
	checks["Delete"] = store.Delete(ctx, "x")
	_, checks["Due"] = store.Due(ctx, now, []string{"h"}, 1)
	_, checks["Advance"] = store.Advance(ctx, tick.Entry{ID: "x"}, tick.Mark{})
	_, checks["LastFired"] = store.LastFired(ctx, "x")
	_, checks["RecordFired"] = store.RecordFired(ctx, "x", now)
	for name, err := range checks {
		if err == nil || !strings.HasPrefix(err.Error(), "tick: postgres: ") {
			t.Errorf("%s = %v", name, err)
		}
	}
}

// failedResult reports an error for the affected row count.
type failedResult struct{}

func (failedResult) LastInsertId() (int64, error) { return 0, nil }
func (failedResult) RowsAffected() (int64, error) { return 0, sql.ErrNoRows }

func TestRowsAffectedError(t *testing.T) {
	if _, err := changed(failedResult{}, nil, "op"); err == nil {
		t.Fatal("changed ignored the error")
	}
}
