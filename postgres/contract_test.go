package postgres

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/tick"
)

// runContract checks the tick.Store semantics on an empty store.
func runContract(t *testing.T, store *Store) {
	ctx := t.Context()
	base := time.Date(2026, 12, 1, 9, 0, 0, 123456789, time.UTC)
	put := func(e tick.Entry, prev tick.Mark) bool {
		t.Helper()
		ok, err := store.Save(ctx, e, prev)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}

	t.Run("round trip", func(t *testing.T) {
		e := tick.Entry{
			ID: "rt", Namespace: "u1", Handler: "remind", Spec: "@every 1h", Location: "Asia/Singapore",
			Payload: []byte{0, 1, 2}, CatchUp: tick.CatchUp{Missed: tick.FireEach, Limit: 3, Within: 90 * time.Minute},
			LastFired: base, NextRun: base.Add(time.Hour),
		}
		if !put(e, tick.Mark{}) {
			t.Fatal("insert failed")
		}
		got, err := store.Entry(ctx, "rt")
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != e.ID || got.Namespace != e.Namespace || got.Handler != e.Handler || got.Spec != e.Spec ||
			got.Location != e.Location || !slices.Equal(got.Payload, e.Payload) || got.CatchUp != e.CatchUp ||
			!got.LastFired.Equal(e.LastFired) || !got.NextRun.Equal(e.NextRun) || got.Paused {
			t.Fatalf("got %+v, want %+v", got, e)
		}
		// Instants keep their nanoseconds, so the run marks compare equal.
		if got.LastFired.Nanosecond() != 123456789 {
			t.Fatalf("last fired = %v", got.LastFired)
		}
		if put(tick.Entry{ID: "rt", Handler: "remind", Spec: "@hourly"}, tick.Mark{}) {
			t.Fatal("Save with a stale mark replaced the entry")
		}
		e.Paused, e.Payload = true, nil
		if !put(e, tick.Mark{LastFired: e.LastFired, NextRun: e.NextRun}) {
			t.Fatal("Save with the current mark failed")
		}
		if got, _ := store.Entry(ctx, "rt"); !got.Paused || got.Payload != nil {
			t.Fatalf("updated = %+v", got)
		}
		if err := store.Delete(ctx, "rt"); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Entry(ctx, "rt"); !errors.Is(err, tick.ErrNotFound) {
			t.Fatalf("Entry after Delete = %v", err)
		}
		if err := store.Delete(ctx, "rt"); !errors.Is(err, tick.ErrNotFound) {
			t.Fatalf("second Delete = %v", err)
		}
	})

	t.Run("listing and due entries", func(t *testing.T) {
		for _, e := range []tick.Entry{
			{ID: "b", Namespace: "n", Handler: "h", Spec: "x", NextRun: base.Add(2 * time.Hour)},
			{ID: "a", Namespace: "n", Handler: "h", Spec: "x", NextRun: base.Add(time.Hour)},
			{ID: "c", Namespace: "n", Handler: "h", Spec: "x", NextRun: base, Paused: true},
			{ID: "d", Namespace: "m", Handler: "g", Spec: "x", NextRun: base},
			{ID: "e", Namespace: "m", Handler: "h", Spec: "x"},
			{ID: "f", Namespace: "m", Handler: "h", Spec: "x", NextRun: base.Add(5 * time.Hour)},
		} {
			put(e, tick.Mark{})
		}
		list, err := store.Entries(ctx, "n")
		if err != nil || len(list) != 3 || list[0].ID != "a" || list[1].ID != "b" || list[2].ID != "c" {
			t.Fatalf("Entries = %+v, %v", list, err)
		}
		due, err := store.Due(ctx, base.Add(3*time.Hour), []string{"h"}, 10)
		if err != nil || len(due) != 2 || due[0].ID != "a" || due[1].ID != "b" {
			t.Fatalf("Due = %+v, %v", due, err)
		}
		due, _ = store.Due(ctx, base.Add(3*time.Hour), []string{"g", "h"}, 2)
		if len(due) != 2 || due[0].ID != "d" || due[1].ID != "a" {
			t.Fatalf("Due with limit = %+v", due)
		}
		if due, err := store.Due(ctx, base.Add(3*time.Hour), nil, 10); due != nil || err != nil {
			t.Fatalf("Due without handlers = %+v, %v", due, err)
		}
	})

	t.Run("advance", func(t *testing.T) {
		adv := tick.Entry{ID: "adv", Handler: "h", Spec: "x", Location: "UTC", NextRun: base}
		put(adv, tick.Mark{})
		put(tick.Entry{ID: "paused", Handler: "h", Spec: "x", NextRun: base, Paused: true}, tick.Mark{})
		next := tick.Mark{LastFired: base, NextRun: base.Add(time.Hour)}
		with := func(change func(*tick.Entry)) tick.Entry {
			e := adv
			change(&e)
			return e
		}
		for i, tc := range []struct {
			prev tick.Entry
			to   tick.Mark
			want bool
		}{
			{tick.Entry{ID: "missing", NextRun: base}, next, false},
			{tick.Entry{ID: "paused", Spec: "x", NextRun: base}, next, false},
			{with(func(e *tick.Entry) { e.NextRun = base.Add(time.Second) }), next, false},
			{with(func(e *tick.Entry) { e.LastFired = base }), next, false},
			{with(func(e *tick.Entry) { e.Spec = "y" }), next, false},
			{with(func(e *tick.Entry) { e.Location = "" }), next, false},
			{adv, next, true},
			{adv, next, false},
			{with(func(e *tick.Entry) { e.LastFired, e.NextRun = next.LastFired, next.NextRun }), tick.Mark{LastFired: next.NextRun}, true},
		} {
			if ok, err := store.Advance(ctx, tc.prev, tc.to); ok != tc.want || err != nil {
				t.Fatalf("#%d: Advance(%+v) = %v, %v", i, tc.prev, ok, err)
			}
		}
		got, _ := store.Entry(ctx, "adv")
		if !got.NextRun.IsZero() || !got.LastFired.Equal(base.Add(time.Hour)) {
			t.Fatalf("advanced = %+v", got)
		}
	})

	t.Run("advance races", func(t *testing.T) {
		put(tick.Entry{ID: "race", Handler: "h", Spec: "x", NextRun: base}, tick.Mark{})
		var wins atomic.Int32
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				ok, err := store.Advance(context.Background(), tick.Entry{ID: "race", Spec: "x", NextRun: base},
					tick.Mark{LastFired: base, NextRun: base.Add(time.Hour)})
				if err != nil {
					t.Error(err)
				}
				if ok {
					wins.Add(1)
				}
			})
		}
		wg.Wait()
		if wins.Load() != 1 {
			t.Fatalf("%d replicas advanced the same occurrence", wins.Load())
		}
	})

	t.Run("durable jobs", func(t *testing.T) {
		if last, err := store.LastFired(ctx, "job"); !last.IsZero() || err != nil {
			t.Fatalf("LastFired = %v, %v", last, err)
		}
		for _, tc := range []struct {
			at   time.Time
			want bool
		}{{base, true}, {base, false}, {base.Add(-time.Hour), false}, {base.Add(time.Hour), true}} {
			if ok, err := store.RecordFired(ctx, "job", tc.at); ok != tc.want || err != nil {
				t.Fatalf("RecordFired(%v) = %v, %v", tc.at, ok, err)
			}
		}
		if last, _ := store.LastFired(ctx, "job"); !last.Equal(base.Add(time.Hour)) {
			t.Fatalf("LastFired = %v", last)
		}
		var wins atomic.Int32
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				ok, err := store.RecordFired(context.Background(), "job", base.Add(2*time.Hour))
				if err != nil {
					t.Error(err)
				}
				if ok {
					wins.Add(1)
				}
			})
		}
		wg.Wait()
		if wins.Load() != 1 {
			t.Fatalf("%d replicas recorded the same occurrence", wins.Load())
		}
	})
}

// recorder collects the firings of a handler or durable job.
type recorder struct {
	mu   sync.Mutex
	runs []time.Time
	f    []tick.Firing
}

func (r *recorder) handle(_ context.Context, f tick.Firing) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runs = append(r.runs, f.Scheduled)
	r.f = append(r.f, f)
	return nil
}

func (r *recorder) job(ctx context.Context) error {
	at, _ := tick.Scheduled(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runs = append(r.runs, at)
	return nil
}

func (r *recorder) ran() []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.runs)
}

// ranAfter fails if one of runs was scheduled after since.
func ranAfter(t *testing.T, what string, runs []time.Time, since time.Time) {
	t.Helper()
	for _, at := range runs {
		if at.After(since) {
			t.Fatalf("%s ran at %v, after %v: %v", what, at, since, runs)
		}
	}
}

// eventually polls cond until it holds or ten seconds pass.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func start(t *testing.T, s *tick.Scheduler) {
	t.Helper()
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
}

// runScheduling checks a scheduler on the store: catch-up after a restart,
// replicas, runtime changes and daylight saving time.
func runScheduling(t *testing.T, store *Store) {
	ctx := t.Context()
	newScheduler := func(rec *recorder) *tick.Scheduler {
		s := &tick.Scheduler{Store: store, PollInterval: 100 * time.Millisecond}
		s.Handle("remind", tick.Handler{Run: rec.handle})
		return s
	}

	t.Run("restart replays missed entries per policy", func(t *testing.T) {
		// Five occurrences came due while no scheduler ran.
		now := time.Now().UTC()
		var spec []string
		for i := 5; i > 0; i-- {
			spec = append(spec, "@once "+now.Add(-time.Duration(i)*time.Hour).Format(time.RFC3339Nano))
		}
		for _, tc := range []struct {
			id     string
			policy tick.CatchUp
		}{
			{"skip", tick.CatchUp{}},
			{"once", tick.CatchUp{Missed: tick.FireOnce}},
			{"each", tick.CatchUp{Missed: tick.FireEach, Limit: 3}},
		} {
			e := tick.Entry{ID: "restart-" + tc.id, Handler: "remind", Spec: strings.Join(spec, "; "), CatchUp: tc.policy,
				NextRun: now.Add(-5 * time.Hour)}
			if ok, err := store.Save(ctx, e, tick.Mark{}); !ok || err != nil {
				t.Fatalf("Save = %v, %v", ok, err)
			}
		}
		var rec recorder
		start(t, newScheduler(&rec))
		eventually(t, "the caught-up runs", func() bool { return len(rec.ran()) == 4 })
		time.Sleep(300 * time.Millisecond)
		want := []time.Time{now.Add(-time.Hour), now.Add(-3 * time.Hour), now.Add(-2 * time.Hour), now.Add(-time.Hour)}
		got := rec.ran()
		slices.SortFunc(got, time.Time.Compare)
		slices.SortFunc(want, time.Time.Compare)
		if !slices.EqualFunc(got, want, time.Time.Equal) {
			t.Fatalf("runs = %v, want %v", got, want)
		}
		for _, id := range []string{"skip", "once", "each"} {
			e, _ := store.Entry(ctx, "restart-"+id)
			if !e.LastFired.Equal(now.Add(-time.Hour)) || !e.NextRun.IsZero() {
				t.Fatalf("%s marks = %v, %v", id, e.LastFired, e.NextRun)
			}
			if err := store.Delete(ctx, "restart-"+id); err != nil {
				t.Fatal(err)
			}
		}
	})

	t.Run("restart replays a durable job", func(t *testing.T) {
		now := time.Now().UTC()
		if _, err := store.RecordFired(ctx, "report", now.Truncate(time.Hour).Add(-3*time.Hour)); err != nil {
			t.Fatal(err)
		}
		var rec recorder
		s := &tick.Scheduler{Store: store}
		s.Add(tick.Job{Name: "report", Schedule: tick.Every(time.Hour), Run: rec.job, Durable: true,
			CatchUp: tick.CatchUp{Missed: tick.FireEach}})
		start(t, s)
		eventually(t, "the caught-up runs", func() bool { return len(rec.ran()) >= 3 })
		if got := rec.ran(); len(got) != 3 || !got[2].Equal(now.Truncate(time.Hour)) {
			t.Fatalf("runs = %v", got)
		}
	})

	t.Run("two schedulers fire each occurrence once", func(t *testing.T) {
		var rec, pulses recorder
		var first, second *tick.Scheduler
		for _, s := range []**tick.Scheduler{&first, &second} {
			*s = newScheduler(&rec)
			(*s).Add(tick.Job{Name: "pulse", Schedule: tick.Every(200 * time.Millisecond), Run: pulses.job, Durable: true})
			start(t, *s)
		}
		if _, err := first.Save(ctx, tick.Entry{ID: "replicas", Handler: "remind", Spec: "@every 1s"}); err != nil {
			t.Fatal(err)
		}
		eventually(t, "runs on both schedulers", func() bool { return len(rec.ran()) >= 3 && len(pulses.ran()) >= 15 })
		_ = first.Close()
		_ = second.Close()
		for name, want := range map[string]int{"entry": 3, "durable job": 15} {
			got := rec.ran()
			if name != "entry" {
				got = pulses.ran()
			}
			seen := map[string]int{}
			for _, at := range got {
				seen[at.UTC().Format(time.RFC3339Nano)]++
			}
			for at, n := range seen {
				if n != 1 {
					t.Fatalf("%s occurrence %s ran %d times", name, at, n)
				}
			}
			if len(got) < want {
				t.Fatalf("%s: only %d runs: %v", name, len(got), got)
			}
		}
		if err := store.Delete(ctx, "replicas"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("add, pause and remove at run time", func(t *testing.T) {
		var rec recorder
		s := newScheduler(&rec)
		start(t, s)
		if _, err := s.Save(ctx, tick.Entry{ID: "live", Handler: "remind", Spec: "*/1 * * * * *", Payload: []byte("p")}); err != nil {
			t.Fatal(err)
		}
		eventually(t, "a run", func() bool { return len(rec.ran()) > 0 })
		if _, err := s.Pause(ctx, "live", true); err != nil {
			t.Fatal(err)
		}
		// An occurrence claimed before the pause may still run, however slow
		// the database is; none scheduled after it may.
		pausedAt := time.Now()
		time.Sleep(1500 * time.Millisecond)
		ranAfter(t, "a paused entry", rec.ran(), pausedAt)
		paused := len(rec.ran())
		if _, err := s.Pause(ctx, "live", false); err != nil {
			t.Fatal(err)
		}
		eventually(t, "a run after resuming", func() bool { return len(rec.ran()) > paused })
		if err := s.Remove(ctx, "live"); err != nil {
			t.Fatal(err)
		}
		removedAt := time.Now()
		time.Sleep(1500 * time.Millisecond)
		ranAfter(t, "a removed entry", rec.ran(), removedAt)
		rec.mu.Lock()
		defer rec.mu.Unlock()
		if string(rec.f[0].Entry.Payload) != "p" {
			t.Fatalf("payload = %q", rec.f[0].Entry.Payload)
		}
	})

	t.Run("daylight saving time", func(t *testing.T) {
		ny, err := time.LoadLocation("America/New_York")
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range []tick.Entry{
			// 02:30 on March 7 to 10; it does not exist on March 8, 2026.
			{ID: "spring", Spec: "30 2 7-10 3 *", NextRun: time.Date(2026, 3, 7, 2, 30, 0, 0, ny)},
			// 01:30 on November 1; it happens twice in 2026.
			{ID: "fall", Spec: "30 1 1 11 *", NextRun: time.Date(2026, 11, 1, 1, 30, 0, 0, ny)},
		} {
			e.Handler, e.Location = "remind", "America/New_York"
			e.CatchUp = tick.CatchUp{Missed: tick.FireEach, Limit: 1000}
			if ok, err := store.Save(ctx, e, tick.Mark{}); !ok || err != nil {
				t.Fatalf("Save = %v, %v", ok, err)
			}
		}
		var rec recorder
		start(t, newScheduler(&rec))
		eventually(t, "the 2026 runs", func() bool { return len(rec.ran()) >= 5 })
		time.Sleep(300 * time.Millisecond)
		var in2026 []time.Time
		for _, at := range rec.ran() {
			if at.Year() == 2026 {
				in2026 = append(in2026, at.UTC())
			}
		}
		slices.SortFunc(in2026, time.Time.Compare)
		want := []time.Time{
			time.Date(2026, 3, 7, 7, 30, 0, 0, time.UTC),  // 02:30 EST
			time.Date(2026, 3, 8, 7, 0, 0, 0, time.UTC),   // 03:00 EDT, at the switch
			time.Date(2026, 3, 9, 6, 30, 0, 0, time.UTC),  // 02:30 EDT
			time.Date(2026, 3, 10, 6, 30, 0, 0, time.UTC), // 02:30 EDT
			time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC), // 01:30 EDT only
		}
		if !slices.EqualFunc(in2026, want, time.Time.Equal) {
			t.Fatalf("2026 runs = %v, want %v", in2026, want)
		}
	})
}
