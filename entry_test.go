package tick

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func handlerScheduler(t *testing.T, store Store, rec *recorder, h Handler) *Scheduler {
	t.Helper()
	if h.Run == nil {
		h.Run = rec.handle
	}
	s := &Scheduler{Store: store, Observe: rec.observe}
	s.Handle("remind", h)
	return s
}

func save(t *testing.T, s *Scheduler, e Entry) Entry {
	t.Helper()
	saved, err := s.Save(t.Context(), e)
	if err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return saved
}

func (r *recorder) lastFiring() Firing {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.firings[len(r.firings)-1]
}

func TestEntryLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var store MemoryStore
		var rec recorder
		s := handlerScheduler(t, &store, &rec, Handler{})
		startScheduler(t, s)
		defer s.Close()

		e := save(t, s, Entry{ID: "r1", Namespace: "u1", Handler: "remind", Spec: "@every 10m", Payload: []byte("hi"),
			LastFired: start.Add(-time.Hour), NextRun: start})
		if !e.NextRun.Equal(start.Add(10*time.Minute)) || !e.LastFired.IsZero() {
			t.Fatalf("saved = %+v", e)
		}
		if len(rec.ran()) != 0 {
			t.Fatal("a new entry fired at registration")
		}
		waitForTick(10 * time.Minute)
		f := rec.lastFiring()
		if !f.Scheduled.Equal(start.Add(10*time.Minute)) || string(f.Entry.Payload) != "hi" || f.Missed ||
			!f.Entry.LastFired.Equal(f.Scheduled) || !f.Entry.NextRun.Equal(start.Add(20*time.Minute)) {
			t.Fatalf("firing = %+v", f)
		}
		if ev := rec.event(0); ev.Job != "remind" || ev.Entry != "r1" || ev.Outcome != Succeeded {
			t.Fatalf("event = %+v", ev)
		}

		e.Payload = []byte("yo")
		e.CatchUp = CatchUp{Missed: FireOnce}
		if e = save(t, s, e); !e.NextRun.Equal(start.Add(20 * time.Minute)) {
			t.Fatalf("a payload change rescheduled the entry: %+v", e)
		}
		if _, err := s.Pause(t.Context(), "r1", true); err != nil {
			t.Fatal(err)
		}
		waitForTick(20 * time.Minute)
		if got := rec.ran(); len(got) != 1 {
			t.Fatalf("a paused entry fired: %v", got)
		}
		e, err := s.Pause(t.Context(), "r1", false)
		if err != nil {
			t.Fatal(err)
		}
		if !e.NextRun.Equal(start.Add(40 * time.Minute)) {
			t.Fatalf("resumed = %+v", e)
		}
		synctest.Wait()
		if got := rec.ran(); len(got) != 1 {
			t.Fatalf("resuming replayed the paused occurrences: %v", got)
		}
		waitForTick(10 * time.Minute)
		if f := rec.lastFiring(); !f.Scheduled.Equal(start.Add(40*time.Minute)) || string(f.Entry.Payload) != "yo" {
			t.Fatalf("firing = %+v", f)
		}

		e.Spec = "@every 1h"
		if e = save(t, s, e); !e.NextRun.Equal(start.Add(time.Hour)) {
			t.Fatalf("a spec change kept the old next run: %+v", e)
		}
		if list, _ := store.Entries(t.Context(), "u1"); len(list) != 1 || list[0].ID != "r1" {
			t.Fatalf("entries = %+v", list)
		}
		if err := s.Remove(t.Context(), "r1"); err != nil {
			t.Fatal(err)
		}
		waitForTick(2 * time.Hour)
		if got := rec.ran(); len(got) != 2 {
			t.Fatalf("a removed entry fired: %v", got)
		}
		if err := s.Remove(t.Context(), "r1"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Remove = %v", err)
		}
		if _, err := s.Pause(t.Context(), "r1", true); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Pause = %v", err)
		}
	})
}

func TestEntryOnceIsKeptAfterFiring(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var store MemoryStore
		var rec recorder
		s := handlerScheduler(t, &store, &rec, Handler{})
		startScheduler(t, s)
		defer s.Close()
		at := start.Add(90 * time.Second).UTC()
		e := save(t, s, Entry{ID: "once", Handler: "remind", Spec: "@once " + at.Format(time.RFC3339Nano)})
		waitForTick(2 * time.Minute)
		stored, err := store.Entry(t.Context(), "once")
		if err != nil || !stored.NextRun.IsZero() || !stored.LastFired.Equal(at) || len(rec.ran()) != 1 {
			t.Fatalf("stored = %+v, %v; runs = %v", stored, err, rec.ran())
		}
		// Editing the payload of an exhausted entry keeps it exhausted.
		e.Payload = []byte("x")
		if e = save(t, s, e); !e.NextRun.IsZero() {
			t.Fatalf("saved = %+v", e)
		}
	})
}

func TestEntryChangedOnAnotherReplica(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var store MemoryStore
		var rec recorder
		s := handlerScheduler(t, &store, &rec, Handler{})
		s.PollInterval = 5 * time.Second
		startScheduler(t, s)
		defer s.Close()
		api := &Scheduler{Store: &store} // A replica that only edits entries.
		at := start.Add(2 * time.Second).UTC()
		save(t, api, Entry{ID: "r", Handler: "remind", Spec: "@once " + at.Format(time.RFC3339)})
		waitForTick(5 * time.Second)
		if f := rec.lastFiring(); !f.Scheduled.Equal(at) || f.Missed {
			t.Fatalf("firing = %+v", f)
		}
	})
}

func TestEntryRestartCatchUp(t *testing.T) {
	h := time.Hour
	for _, tc := range []struct {
		policy CatchUp
		want   []time.Duration
	}{
		{CatchUp{}, nil},
		{CatchUp{Missed: FireOnce}, []time.Duration{4 * h}},
		{CatchUp{Missed: FireEach, Limit: 2}, []time.Duration{3 * h, 4 * h}},
		{CatchUp{Missed: FireEach, Within: 150 * time.Minute}, []time.Duration{2 * h, 3 * h, 4 * h}},
	} {
		t.Run(fmt.Sprint(tc.policy), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var store MemoryStore
				var rec recorder
				first := handlerScheduler(t, &store, &rec, Handler{})
				startScheduler(t, first)
				defer first.Close()
				save(t, first, Entry{ID: "r", Handler: "remind", Spec: "@every 1h", CatchUp: tc.policy})
				waitForTick(90 * time.Minute)
				first.Close()
				rec.reset()

				waitForTick(3 * h) // Down through 02:00, 03:00 and 04:00.
				second := handlerScheduler(t, &store, &rec, Handler{})
				startScheduler(t, second)
				defer second.Close()
				if got := rec.ran(); !sameInstants(got, instants(start, tc.want...)) {
					t.Fatalf("caught-up runs = %v, want offsets %v", got, tc.want)
				}
				for _, f := range rec.allFirings() {
					if !f.Missed {
						t.Fatalf("caught-up firing not marked missed: %+v", f)
					}
				}
				waitForTick(30 * time.Minute)
				if got := rec.ran(); len(got) != len(tc.want)+1 || !got[len(got)-1].Equal(start.Add(5*h)) {
					t.Fatalf("runs after resuming = %v", got)
				}
			})
		})
	}
}

func TestEntryFiresOnceAcrossReplicas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var store MemoryStore
		var rec recorder
		replicas := make([]*Scheduler, 3)
		for i := range replicas {
			replicas[i] = handlerScheduler(t, &store, &rec, Handler{})
			startScheduler(t, replicas[i])
			defer replicas[i].Close()
		}
		save(t, replicas[0], Entry{ID: "r", Handler: "remind", Spec: "@every 1m"})
		waitForTick(5 * time.Minute)
		if got := rec.ran(); !sameInstants(got, instants(start, time.Minute, 2*time.Minute, 3*time.Minute, 4*time.Minute, 5*time.Minute)) {
			t.Fatalf("runs = %v", got)
		}
		if got := rec.outcomes(); got[Succeeded] != 5 || got[Failed] != 0 {
			t.Fatalf("outcomes = %v", got)
		}
	})
}

func TestEntryBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var store MemoryStore
		var rec recorder
		s := handlerScheduler(t, &store, &rec, Handler{})
		at := time.Now().Add(time.Minute).UTC().Format(time.RFC3339)
		for i := range 2*pollBatch + 1 {
			save(t, s, Entry{ID: fmt.Sprint("r", i), Handler: "remind", Spec: "@once " + at})
		}
		save(t, s, Entry{ID: "other", Handler: "unknown", Spec: "@once " + at})
		startScheduler(t, s)
		defer s.Close()
		waitForTick(time.Minute)
		if got := len(rec.ran()); got != 2*pollBatch+1 {
			t.Fatalf("ran %d entries", got)
		}
		if other, _ := store.Entry(t.Context(), "other"); other.NextRun.IsZero() {
			t.Fatal("an entry without a local handler was advanced")
		}
	})
}

func TestEntryTimeZones(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	sleepUntil := func(at time.Time) { time.Sleep(time.Until(at)) }
	t.Run("spring forward", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sleepUntil(time.Date(2026, 3, 7, 12, 0, 0, 0, ny))
			var store MemoryStore
			var rec recorder
			s := handlerScheduler(t, &store, &rec, Handler{})
			e := save(t, s, Entry{ID: "r", Handler: "remind", Spec: "30 2 * * *", Location: "America/New_York"})
			// 02:30 does not exist on March 8; the run moves to the switch.
			if want := time.Date(2026, 3, 8, 3, 0, 0, 0, ny); !e.NextRun.Equal(want) {
				t.Fatalf("next run = %v, want %v", e.NextRun, want)
			}
			startScheduler(t, s)
			defer s.Close()
			waitForTick(time.Until(time.Date(2026, 3, 9, 12, 0, 0, 0, ny)))
			want := []time.Time{time.Date(2026, 3, 8, 3, 0, 0, 0, ny), time.Date(2026, 3, 9, 2, 30, 0, 0, ny)}
			if got := rec.ran(); !sameInstants(got, want) {
				t.Fatalf("runs = %v, want %v", got, want)
			}
			if loc := rec.lastFiring().Scheduled.Location(); loc.String() != "America/New_York" {
				t.Fatalf("firing location = %v", loc)
			}
		})
	})
	t.Run("fall back", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sleepUntil(time.Date(2026, 10, 31, 12, 0, 0, 0, ny))
			var store MemoryStore
			var rec recorder
			s := handlerScheduler(t, &store, &rec, Handler{})
			save(t, s, Entry{ID: "r", Handler: "remind", Spec: "30 1 * * *", Location: "America/New_York"})
			startScheduler(t, s)
			defer s.Close()
			waitForTick(time.Until(time.Date(2026, 11, 1, 12, 0, 0, 0, ny)))
			// 01:30 happens twice on November 1; only the first one runs.
			want := []time.Time{time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC)}
			if got := rec.ran(); !sameInstants(got, want) {
				t.Fatalf("runs = %v, want %v", got, want)
			}
		})
	})
	t.Run("catch up across a change", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sleepUntil(time.Date(2026, 3, 6, 12, 0, 0, 0, ny))
			var store MemoryStore
			var rec recorder
			api := &Scheduler{Store: &store}
			save(t, api, Entry{ID: "r", Handler: "remind", Spec: "30 2 * * *", Location: "America/New_York",
				CatchUp: CatchUp{Missed: FireEach}})
			sleepUntil(time.Date(2026, 3, 10, 12, 0, 0, 0, ny))
			s := handlerScheduler(t, &store, &rec, Handler{})
			startScheduler(t, s)
			defer s.Close()
			want := []time.Time{
				time.Date(2026, 3, 7, 7, 30, 0, 0, time.UTC), // 02:30 EST
				time.Date(2026, 3, 8, 7, 0, 0, 0, time.UTC),  // 03:00 EDT, the switch
				time.Date(2026, 3, 9, 6, 30, 0, 0, time.UTC), // 02:30 EDT
				time.Date(2026, 3, 10, 6, 30, 0, 0, time.UTC),
			}
			if got := rec.ran(); !sameInstants(got, want) {
				t.Fatalf("runs = %v, want %v", got, want)
			}
		})
	})
}

func TestSaveValidation(t *testing.T) {
	s := &Scheduler{Store: &MemoryStore{}}
	past := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	for name, e := range map[string]Entry{
		"no ID":       {Handler: "h", Spec: "@hourly"},
		"no handler":  {ID: "x", Spec: "@hourly"},
		"bad spec":    {ID: "x", Handler: "h", Spec: "every hour"},
		"bad zone":    {ID: "x", Handler: "h", Spec: "@hourly", Location: "Mars/Olympus"},
		"past once":   {ID: "x", Handler: "h", Spec: "@once " + past},
		"bad catchup": {ID: "x", Handler: "h", Spec: "@hourly", CatchUp: CatchUp{Missed: 9}},
	} {
		if _, err := s.Save(t.Context(), e); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: Save = %v", name, err)
		}
	}
}

// racyStore loses the first n compare-and-sets of Save.
type racyStore struct {
	MemoryStore
	mu   sync.Mutex
	lose int
}

func (r *racyStore) Save(ctx context.Context, e Entry, prev Mark) (bool, error) {
	r.mu.Lock()
	lose := r.lose > 0
	r.lose--
	r.mu.Unlock()
	if lose {
		return false, nil
	}
	return r.MemoryStore.Save(ctx, e, prev)
}

func TestSaveConflicts(t *testing.T) {
	e := Entry{ID: "x", Handler: "h", Spec: "@hourly"}
	retried := &Scheduler{Store: &racyStore{lose: 2}}
	if _, err := retried.Save(t.Context(), e); err != nil {
		t.Fatalf("Save after conflicts = %v", err)
	}
	stuck := &Scheduler{Store: &racyStore{lose: 100}}
	if _, err := stuck.Save(t.Context(), e); err == nil || !strings.Contains(err.Error(), "keeps changing") {
		t.Fatalf("Save = %v", err)
	}
	boom := errors.New("boom")
	for _, op := range []string{"entry", "save"} {
		store := &faultyStore{}
		store.set(op, boom)
		if _, err := (&Scheduler{Store: store}).Save(t.Context(), e); !errors.Is(err, boom) {
			t.Errorf("%s failure: Save = %v", op, err)
		}
	}
	store := &faultyStore{}
	store.set("delete", boom)
	if err := (&Scheduler{Store: store}).Remove(t.Context(), "x"); !errors.Is(err, boom) {
		t.Errorf("Remove = %v", err)
	}
}

func TestEntryStoreFailures(t *testing.T) {
	boom := errors.New("boom")
	synctest.Test(t, func(t *testing.T) {
		store := &faultyStore{}
		logger, buf, mu := capture()
		var rec recorder
		s := handlerScheduler(t, store, &rec, Handler{})
		s.Logger = logger
		save(t, s, Entry{ID: "r", Handler: "remind", Spec: "@every 1m"})
		store.set("due", boom)
		startScheduler(t, s)
		defer s.Close()
		if !strings.Contains(logged(buf, mu), "reading due entries failed") {
			t.Fatalf("log = %s", logged(buf, mu))
		}
		store.set("due", nil)
		store.set("advance", boom)
		waitForTick(time.Minute)
		if got := rec.outcomes(); got[Failed] != 1 || len(rec.ran()) != 0 {
			t.Fatalf("outcomes = %v", got)
		}
		if e := rec.event(0); e.Entry != "r" || !errors.Is(e.Err, boom) {
			t.Fatalf("event = %+v", e)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		var store MemoryStore
		logger, buf, mu := capture()
		var rec recorder
		s := handlerScheduler(t, &store, &rec, Handler{})
		s.Logger = logger
		// Another writer stored an entry that Save would have rejected.
		bad := Entry{ID: "bad", Handler: "remind", Spec: "whenever", NextRun: time.Now().Add(time.Second)}
		dense := Entry{ID: "dense", Handler: "remind", Spec: "@every 1ns", NextRun: bad.NextRun}
		// A store wrapped the next run of these, which is after 2262.
		far := Entry{ID: "far", Handler: "remind", Spec: "@once 2300-01-01T00:00:00Z", CatchUp: CatchUp{Missed: FireOnce},
			NextRun: time.Unix(0, time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())}
		rare := Entry{ID: "rare", Handler: "remind", Spec: "@every 2498000h", CatchUp: far.CatchUp, NextRun: far.NextRun}
		for _, e := range []Entry{bad, dense, far, rare} {
			if _, err := store.Save(t.Context(), e, Mark{}); err != nil {
				t.Fatal(err)
			}
		}
		startScheduler(t, s)
		defer s.Close()
		waitForTick(time.Second)
		if !strings.Contains(logged(buf, mu), "stored entry is invalid and is stopped") {
			t.Fatalf("log = %s", logged(buf, mu))
		}
		if len(rec.ran()) != 0 {
			t.Fatalf("invalid entries ran: %v", rec.ran())
		}
		for _, id := range []string{"bad", "dense", "far", "rare"} {
			if e, _ := store.Entry(t.Context(), id); !e.NextRun.IsZero() {
				t.Fatalf("invalid entry still scheduled: %+v", e)
			}
		}
		for _, e := range []Entry{dense, far, rare} {
			e.ID = "new " + e.ID
			if _, err := s.Save(t.Context(), e); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Save of %s: %v", e.ID, err)
			}
		}
		// One whose last run before 2262 has come ends with it.
		last := Entry{ID: "last", Handler: "remind", Spec: rare.Spec, CatchUp: far.CatchUp, NextRun: time.Now()}
		if _, err := store.Save(t.Context(), last, Mark{}); err != nil {
			t.Fatal(err)
		}
		waitForTick(time.Minute)
		if e, _ := store.Entry(t.Context(), "last"); !e.NextRun.IsZero() || len(rec.ran()) != 1 {
			t.Fatalf("%+v after %d runs", e, len(rec.ran()))
		}
	})
	synctest.Test(t, func(t *testing.T) {
		var store MemoryStore
		logger, buf, mu := capture()
		var rec recorder
		s := handlerScheduler(t, &store, &rec, Handler{})
		s.Logger = logger
		// Another writer stored a catch-up policy that Save would have
		// rejected; sizing the replay by it used to panic the poll loop.
		bad := Entry{ID: "bad", Handler: "remind", Spec: "@every 1m", CatchUp: CatchUp{Missed: FireEach, Limit: -1},
			NextRun: time.Now().Add(-time.Hour)}
		if _, err := store.Save(t.Context(), bad, Mark{}); err != nil {
			t.Fatal(err)
		}
		startScheduler(t, s)
		defer s.Close()
		waitForTick(time.Second)
		if !strings.Contains(logged(buf, mu), "stored entry is invalid and is stopped") {
			t.Fatalf("log = %s", logged(buf, mu))
		}
		if e, _ := store.Entry(t.Context(), "bad"); !e.NextRun.IsZero() || len(rec.ran()) != 0 {
			t.Fatalf("invalid entry still scheduled: %+v", e)
		}
	})
}

func TestEntryOverlap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec recorder
		release := make(chan struct{})
		s := handlerScheduler(t, &MemoryStore{}, &rec, Handler{Run: func(ctx context.Context, f Firing) error {
			if attrs := LogAttrs(ctx); len(attrs) != 4 || attrs[3].Value.String() != f.Entry.ID {
				t.Errorf("attrs = %v", attrs)
			}
			<-release
			return nil
		}})
		startScheduler(t, s)
		defer s.Close()
		save(t, s, Entry{ID: "slow", Handler: "remind", Spec: "@every 1m"})
		waitForTick(2 * time.Minute)
		if got := rec.outcomes(); got[Overlapped] != 1 {
			t.Fatalf("outcomes = %v", got)
		}
		close(release)
		synctest.Wait()
	})
}

// A Concurrent entry with two overlapping runs keeps its loop until both
// finish: the end of the first run must not let pruneLoops drop it.
func TestPruneKeepsConcurrentRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec recorder
		release := make(chan struct{}, 2)
		s := handlerScheduler(t, &MemoryStore{}, &rec, Handler{Overlap: Concurrent, Run: func(context.Context, Firing) error {
			<-release
			return nil
		}})
		s.PollInterval = time.Second
		save(t, s, Entry{ID: "c", Handler: "remind", Spec: "@every 1m"})
		startScheduler(t, s)
		defer s.Close()
		waitForTick(2 * time.Minute) // Two runs are active.
		s.mu.Lock()
		loop := s.entries["remind/c"]
		s.mu.Unlock()
		release <- struct{}{} // One of them finishes.
		waitForTick(2 * time.Second)
		s.mu.Lock()
		kept, active := s.entries["remind/c"] == loop, loop.active
		s.mu.Unlock()
		if !kept || active != 1 {
			t.Fatalf("loop kept = %v, active = %d", kept, active)
		}
		release <- struct{}{}
		synctest.Wait()
	})
}

func TestFireAllBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec recorder
		s := &Scheduler{Store: &MemoryStore{}, Observe: rec.observe}
		startScheduler(t, s)
		started, release := make(chan struct{}), make(chan struct{})
		run := func(context.Context) error {
			started <- struct{}{}
			<-release
			return nil
		}
		now := time.Now()
		batch := []occurrence{{scheduled: now, claimed: true, exact: true, run: run}, {scheduled: now.Add(time.Second), claimed: true, exact: true, run: run}}
		s.mu.Lock()
		loop := s.newLoop(Job{Name: "batch"}, "")
		loop.active = 1
		s.mu.Unlock()
		loop.fireAll(batch) // Overlaps the active run.
		if got := rec.outcomes(); got[Overlapped] != 2 {
			t.Fatalf("outcomes = %v", got)
		}
		s.mu.Lock()
		loop.active = 0
		s.mu.Unlock()
		loop.fireAll(batch)
		<-started
		done := make(chan error)
		go func() { done <- s.Shutdown(context.Background()) }()
		synctest.Wait()
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := rec.outcomes(); got[Succeeded] != 1 || got[Canceled] != 1 {
			t.Fatalf("outcomes = %v", got)
		}
		loop.fireAll(batch) // After shutdown: ignored.
		if got := rec.outcomes(); got[Canceled] != 1 {
			t.Fatalf("outcomes = %v", got)
		}
	})
}

// keyHolder records the keys of the leases it grants.
type keyHolder struct {
	MemoryClaimer
	mu   sync.Mutex
	keys []string
}

func (k *keyHolder) Hold(ctx context.Context, job string, expires time.Time) (func(context.Context) error, bool, error) {
	k.mu.Lock()
	k.keys = append(k.keys, job)
	k.mu.Unlock()
	return k.MemoryClaimer.Hold(ctx, job, expires)
}

func TestEntryLeaseKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec recorder
		holder := &keyHolder{}
		s := handlerScheduler(t, &MemoryStore{}, &rec, Handler{Timeout: time.Minute})
		s.Claimer = holder
		startScheduler(t, s)
		defer s.Close()
		save(t, s, Entry{ID: "r", Handler: "remind", Spec: "@every 1m"})
		waitForTick(time.Minute)
		holder.mu.Lock()
		defer holder.mu.Unlock()
		if len(holder.keys) != 1 || holder.keys[0] != "remind/r" || len(rec.ran()) != 1 {
			t.Fatalf("keys = %v, runs = %v", holder.keys, rec.ran())
		}
	})
}

func TestMemoryStore(t *testing.T) {
	ctx := t.Context()
	var m MemoryStore
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	put := func(e Entry) {
		if ok, err := m.Save(ctx, e, Mark{}); !ok || err != nil {
			t.Fatalf("Save(%s) = %v, %v", e.ID, ok, err)
		}
	}
	put(Entry{ID: "b", Namespace: "n", Handler: "h", NextRun: base.Add(2 * time.Hour)})
	put(Entry{ID: "a", Namespace: "n", Handler: "h", NextRun: base.Add(time.Hour)})
	put(Entry{ID: "c", Namespace: "n", Handler: "h", NextRun: base.Add(time.Hour), Paused: true})
	put(Entry{ID: "d", Namespace: "other", Handler: "g", NextRun: base})
	put(Entry{ID: "e", Namespace: "other", Handler: "h"})
	list, _ := m.Entries(ctx, "n")
	if len(list) != 3 || list[0].ID != "a" || list[2].ID != "c" {
		t.Fatalf("Entries = %+v", list)
	}
	due, _ := m.Due(ctx, base.Add(3*time.Hour), []string{"h"}, 10)
	if len(due) != 2 || due[0].ID != "a" || due[1].ID != "b" {
		t.Fatalf("Due = %+v", due)
	}
	if due, _ := m.Due(ctx, base.Add(3*time.Hour), []string{"h", "g"}, 2); len(due) != 2 || due[0].ID != "d" {
		t.Fatalf("Due with limit = %+v", due)
	}
	if ok, _ := m.Save(ctx, Entry{ID: "a"}, Mark{}); ok {
		t.Fatal("Save with a stale mark succeeded")
	}
	next := Mark{LastFired: base.Add(time.Hour), NextRun: base.Add(3 * time.Hour)}
	for _, tc := range []struct {
		prev Entry
		want bool
	}{
		{Entry{ID: "missing"}, false},
		{Entry{ID: "c", NextRun: base.Add(time.Hour)}, false},
		{Entry{ID: "a", NextRun: base}, false},
		{Entry{ID: "a", NextRun: base.Add(time.Hour), Spec: "@hourly"}, false},
		{Entry{ID: "a", NextRun: base.Add(time.Hour), Location: "UTC"}, false},
		{Entry{ID: "a", NextRun: base.Add(time.Hour)}, true},
		{Entry{ID: "a", NextRun: base.Add(time.Hour)}, false},
	} {
		if ok, _ := m.Advance(ctx, tc.prev, next); ok != tc.want {
			t.Errorf("Advance(%+v) = %v", tc.prev, ok)
		}
	}
	if err := m.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Entry(ctx, "a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Entry = %v", err)
	}
	if err := m.Delete(ctx, "a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Delete = %v", err)
	}
	for _, tc := range []struct {
		at   time.Time
		want bool
	}{{base, true}, {base, false}, {base.Add(-time.Hour), false}, {base.Add(time.Hour), true}} {
		if ok, _ := m.RecordFired(ctx, "job", tc.at); ok != tc.want {
			t.Errorf("RecordFired(%v) = %v", tc.at, ok)
		}
	}
	if last, _ := m.LastFired(ctx, "job"); !last.Equal(base.Add(time.Hour)) {
		t.Fatalf("LastFired = %v", last)
	}
}

// stuckStore blocks its first Due call until the context ends, like a
// database that stops answering.
type stuckStore struct {
	MemoryStore
	calls atomic.Int32
}

func (s *stuckStore) Due(ctx context.Context, until time.Time, handlers []string, limit int) ([]Entry, error) {
	if s.calls.Add(1) == 1 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.MemoryStore.Due(ctx, until, handlers, limit)
}

func TestPollStoreTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &stuckStore{}
		logger, buf, mu := capture()
		var rec recorder
		s := handlerScheduler(t, store, &rec, Handler{})
		s.Logger = logger
		s.PollInterval = time.Second
		save(t, s, Entry{ID: "r", Handler: "remind", Spec: "@every 1m"})
		startScheduler(t, s)
		defer s.Close()
		waitForTick(storeTimeout)
		if !strings.Contains(logged(buf, mu), "reading due entries failed") {
			t.Fatalf("log = %s", logged(buf, mu))
		}
		waitForTick(time.Minute)
		if len(rec.ran()) != 1 {
			t.Fatalf("ran = %v", rec.ran())
		}
	})
}
