// Package postgres provides a tick.Store that keeps schedule entries and
// the run bookkeeping of durable jobs in PostgreSQL through cask.
//
// Create the tables with the statements from [Store.Schema], for example in
// a cask migration, and set the store as tick.Scheduler.Store on every
// replica. Operations join the cask transaction carried by their context, so
// an entry can be saved in the same transaction as the business row it
// belongs to.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/errs"
	"github.com/luminyra/tick"
)

// Config configures a Store.
type Config struct {
	// Table is the prefix of the two tables, <Table>_schedules and
	// <Table>_runs. It must be a plain SQL identifier, optionally qualified
	// with a schema. Empty means "tick".
	Table string
}

// Store is a [tick.Store] in PostgreSQL. It is safe for concurrent use.
//
// Instants are stored as int64 nanoseconds since the Unix epoch, so they
// round-trip exactly; PostgreSQL timestamps would truncate them to
// microseconds and break the compare-and-set of the run marks.
type Store struct {
	db              *cask.DB
	schedules, runs string
}

var _ tick.Store = (*Store)(nil)

// New returns a Store on db, which must use the cask.Postgres dialect.
// cask.SQLite also works, for tests and single-node deployments.
func New(db *cask.DB, cfg Config) (*Store, error) {
	if db == nil {
		return nil, errs.New("tick: postgres: nil DB")
	}
	if name := db.Dialect().Name(); name != cask.Postgres.Name() && name != cask.SQLite.Name() {
		return nil, errs.New("tick: postgres: unsupported dialect " + name)
	}
	table := cfg.Table
	if table == "" {
		table = "tick"
	}
	if !identifier(table) {
		return nil, errs.New("tick: postgres: invalid table prefix " + table)
	}
	return &Store{db: db, schedules: table + "_schedules", runs: table + "_runs"}, nil
}

// identifier accepts a name of letters, digits and underscores that does
// not start with a digit, optionally qualified with a schema name.
func identifier(s string) bool {
	parts := strings.Split(s, ".")
	if len(parts) > 2 {
		return false
	}
	for _, part := range parts {
		if part == "" || part[0] >= '0' && part[0] <= '9' {
			return false
		}
		for _, c := range []byte(part) {
			if c != '_' && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') {
				return false
			}
		}
	}
	return true
}

// Schema returns the statements that create the tables and indexes if they
// do not exist.
func (s *Store) Schema() []string {
	return []string{
		"CREATE TABLE IF NOT EXISTS " + s.schedules + ` (
	id            TEXT PRIMARY KEY,
	namespace     TEXT NOT NULL DEFAULT '',
	handler       TEXT NOT NULL,
	spec          TEXT NOT NULL,
	location      TEXT NOT NULL DEFAULT '',
	payload       BYTEA,
	paused        BOOLEAN NOT NULL DEFAULT FALSE,
	missed        INTEGER NOT NULL DEFAULT 0,
	missed_limit  INTEGER NOT NULL DEFAULT 0,
	missed_within BIGINT NOT NULL DEFAULT 0,
	last_fired    BIGINT,
	next_run      BIGINT,
	updated       BIGINT NOT NULL
)`,
		"CREATE INDEX IF NOT EXISTS " + indexName(s.schedules, "due") + " ON " + s.schedules + " (next_run) WHERE NOT paused AND next_run IS NOT NULL",
		"CREATE INDEX IF NOT EXISTS " + indexName(s.schedules, "namespace") + " ON " + s.schedules + " (namespace, id)",
		"CREATE TABLE IF NOT EXISTS " + s.runs + " (job TEXT PRIMARY KEY, last_fired BIGINT NOT NULL)",
	}
}

// indexName names an index after its table, without the table's schema,
// which an index always shares.
func indexName(table, suffix string) string {
	if _, name, ok := strings.Cut(table, "."); ok {
		table = name
	}
	return table + "_" + suffix
}

type row struct {
	ID           string
	Namespace    string
	Handler      string
	Spec         string
	Location     string
	Payload      []byte
	Paused       bool
	Missed       int
	MissedLimit  int
	MissedWithin int64
	LastFired    sql.NullInt64
	NextRun      sql.NullInt64
}

const columns = "id, namespace, handler, spec, location, payload, paused, missed, missed_limit, missed_within, last_fired, next_run"

func (r row) entry() tick.Entry {
	return tick.Entry{
		ID:        r.ID,
		Namespace: r.Namespace,
		Handler:   r.Handler,
		Spec:      r.Spec,
		Location:  r.Location,
		Payload:   r.Payload,
		Paused:    r.Paused,
		CatchUp:   tick.CatchUp{Missed: tick.Missed(r.Missed), Limit: r.MissedLimit, Within: time.Duration(r.MissedWithin)},
		LastFired: instant(r.LastFired),
		NextRun:   instant(r.NextRun),
	}
}

func nanos(t time.Time) sql.NullInt64 {
	if t.IsZero() {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: t.UnixNano(), Valid: true}
}

func instant(n sql.NullInt64) time.Time {
	if !n.Valid {
		return time.Time{}
	}
	return time.Unix(0, n.Int64).UTC()
}

func wrap(err error, op string) error {
	if errors.Is(err, cask.ErrNotFound) {
		err = errors.Join(tick.ErrNotFound, err)
	}
	return errs.Wrap(err, "tick: postgres: "+op)
}

func changed(result sql.Result, err error, op string) (bool, error) {
	if err != nil {
		return false, wrap(err, op)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return false, wrap(err, op)
	}
	return n == 1, nil
}

// Entry implements [tick.Store].
func (s *Store) Entry(ctx context.Context, id string) (tick.Entry, error) {
	r, err := s.db.Get[row](ctx, "SELECT "+columns+" FROM "+s.schedules+" WHERE id = @id", cask.Args{"id": id})
	if err != nil {
		return tick.Entry{}, wrap(err, "entry "+id)
	}
	return r.entry(), nil
}

// Entries implements [tick.Store].
func (s *Store) Entries(ctx context.Context, namespace string) ([]tick.Entry, error) {
	rows, err := s.db.List[row](ctx, "SELECT "+columns+" FROM "+s.schedules+" WHERE namespace = @namespace ORDER BY id",
		cask.Args{"namespace": namespace})
	if err != nil {
		return nil, wrap(err, "entries")
	}
	return entries(rows), nil
}

func entries(rows []row) []tick.Entry {
	list := make([]tick.Entry, len(rows))
	for i, r := range rows {
		list[i] = r.entry()
	}
	return list
}

// Save implements [tick.Store]. The insert, or the update guarded by the
// previous run marks, is a single statement.
func (s *Store) Save(ctx context.Context, e tick.Entry, prev tick.Mark) (bool, error) {
	result, err := s.db.Exec(ctx, "INSERT INTO "+s.schedules+" AS t ("+columns+", updated) "+
		"VALUES (@id, @namespace, @handler, @spec, @location, @payload, @paused, @missed, @missed_limit, @missed_within, @last_fired, @next_run, @now) "+
		"ON CONFLICT (id) DO UPDATE SET namespace = excluded.namespace, handler = excluded.handler, spec = excluded.spec, "+
		"location = excluded.location, payload = excluded.payload, paused = excluded.paused, missed = excluded.missed, "+
		"missed_limit = excluded.missed_limit, missed_within = excluded.missed_within, last_fired = excluded.last_fired, "+
		"next_run = excluded.next_run, updated = excluded.updated "+
		"WHERE t.last_fired IS NOT DISTINCT FROM @prev_fired AND t.next_run IS NOT DISTINCT FROM @prev_next",
		cask.Args{
			"id": e.ID, "namespace": e.Namespace, "handler": e.Handler, "spec": e.Spec, "location": e.Location,
			"payload": e.Payload, "paused": e.Paused, "missed": int(e.CatchUp.Missed), "missed_limit": e.CatchUp.Limit,
			"missed_within": int64(e.CatchUp.Within), "last_fired": nanos(e.LastFired), "next_run": nanos(e.NextRun),
			"now": time.Now().UnixNano(), "prev_fired": nanos(prev.LastFired), "prev_next": nanos(prev.NextRun),
		})
	return changed(result, err, "save "+e.ID)
}

// Delete implements [tick.Store].
func (s *Store) Delete(ctx context.Context, id string) error {
	result, err := s.db.Exec(ctx, "DELETE FROM "+s.schedules+" WHERE id = @id", cask.Args{"id": id})
	deleted, err := changed(result, err, "delete "+id)
	if err == nil && !deleted {
		err = wrap(cask.ErrNotFound, "delete "+id)
	}
	return err
}

// Due implements [tick.Store]. It reads the partial index on next_run.
func (s *Store) Due(ctx context.Context, until time.Time, handlers []string, limit int) ([]tick.Entry, error) {
	if len(handlers) == 0 || limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.List[row](ctx, "SELECT "+columns+" FROM "+s.schedules+
		" WHERE NOT paused AND next_run IS NOT NULL AND next_run <= @until AND handler IN (@handlers)"+
		" ORDER BY next_run, id LIMIT @limit",
		cask.Args{"until": until.UnixNano(), "handlers": handlers, "limit": limit})
	if err != nil {
		return nil, wrap(err, "due")
	}
	return entries(rows), nil
}

// Advance implements [tick.Store] as a single conditional update.
func (s *Store) Advance(ctx context.Context, prev tick.Entry, next tick.Mark) (bool, error) {
	result, err := s.db.Exec(ctx, "UPDATE "+s.schedules+
		" SET last_fired = @last_fired, next_run = @next_run, updated = @now"+
		" WHERE id = @id AND NOT paused AND spec = @spec AND location = @location"+
		" AND last_fired IS NOT DISTINCT FROM @prev_fired AND next_run IS NOT DISTINCT FROM @prev_next",
		cask.Args{
			"id": prev.ID, "spec": prev.Spec, "location": prev.Location,
			"last_fired": nanos(next.LastFired), "next_run": nanos(next.NextRun), "now": time.Now().UnixNano(),
			"prev_fired": nanos(prev.LastFired), "prev_next": nanos(prev.NextRun),
		})
	return changed(result, err, "advance "+prev.ID)
}

// LastFired implements [tick.Store].
func (s *Store) LastFired(ctx context.Context, job string) (time.Time, error) {
	n, err := s.db.Get[int64](ctx, "SELECT last_fired FROM "+s.runs+" WHERE job = @job", cask.Args{"job": job})
	switch {
	case errors.Is(err, cask.ErrNotFound):
		return time.Time{}, nil
	case err != nil:
		return time.Time{}, wrap(err, "last fired "+job)
	}
	return time.Unix(0, n).UTC(), nil
}

// RecordFired implements [tick.Store] as a single upsert that only moves
// the recorded instant forward.
func (s *Store) RecordFired(ctx context.Context, job string, at time.Time) (bool, error) {
	result, err := s.db.Exec(ctx, "INSERT INTO "+s.runs+" AS r (job, last_fired) VALUES (@job, @at) "+
		"ON CONFLICT (job) DO UPDATE SET last_fired = excluded.last_fired WHERE r.last_fired < excluded.last_fired",
		cask.Args{"job": job, "at": at.UnixNano()})
	return changed(result, err, "record fired "+job)
}
