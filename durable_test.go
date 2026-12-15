package tick

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/fp"
)

func instants(base time.Time, offsets ...time.Duration) []time.Time {
	out := make([]time.Time, len(offsets))
	for i, d := range offsets {
		out[i] = base.Add(d)
	}
	return out
}

func sameInstants(a, b []time.Time) bool {
	return slices.EqualFunc(a, b, time.Time.Equal)
}

func TestCatchUpPick(t *testing.T) {
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	h := time.Hour
	missed := instants(base, h, 2*h, 3*h, 4*h)
	now := base.Add(4*h + 30*time.Minute)
	onTime := instants(base, h, 2*h, 3*h, 4*h+30*time.Minute-30*time.Second)
	for _, tc := range []struct {
		name   string
		policy CatchUp
		due    []time.Time
		want   []time.Time
	}{
		{"nothing due", CatchUp{Missed: FireEach}, nil, nil},
		{"skip drops missed", CatchUp{}, missed, []time.Time{}},
		{"skip keeps the current occurrence", CatchUp{}, onTime, onTime[3:]},
		{"once runs the latest missed", CatchUp{Missed: FireOnce}, missed, missed[3:]},
		{"once prefers the current occurrence", CatchUp{Missed: FireOnce}, onTime, onTime[3:]},
		{"each replays up to the default limit", CatchUp{Missed: FireEach}, missed, missed},
		{"each keeps the latest within the limit", CatchUp{Missed: FireEach, Limit: 2}, missed, missed[2:]},
		{"each adds the current occurrence", CatchUp{Missed: FireEach, Limit: 1}, onTime, onTime[2:]},
		{"window drops old occurrences", CatchUp{Missed: FireEach, Within: 2 * h}, missed, missed[2:]},
		{"window can drop every missed one", CatchUp{Missed: FireOnce, Within: time.Minute}, missed, []time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.policy.pick(tc.due, now)
			if !sameInstants(got, tc.want) && !(len(got) == 0 && len(tc.want) == 0) {
				t.Fatalf("pick = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCatchUpValidate(t *testing.T) {
	for _, bad := range []CatchUp{{Missed: -1}, {Missed: FireEach + 1}, {Limit: -1}, {Limit: maxLimit + 1}, {Within: -1}} {
		if bad.validate() == nil {
			t.Errorf("%+v validated", bad)
		}
	}
	if (CatchUp{Missed: FireEach, Limit: maxLimit, Within: time.Hour}).validate() != nil {
		t.Error("valid policy rejected")
	}
}

func everyNext(d time.Duration) nextFunc {
	rule := Every(d)
	return func(after time.Time) fp.Option[time.Time] {
		at := rule.Next(after)
		return fp.OptionOf(at, !at.IsZero())
	}
}

func TestDueInstants(t *testing.T) {
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	t.Run("not yet due", func(t *testing.T) {
		if got := dueInstants(everyNext(time.Hour), base.Add(time.Hour), base, 3); got != nil {
			t.Fatalf("got %v", got)
		}
	})
	t.Run("whole range", func(t *testing.T) {
		got := dueInstants(everyNext(time.Hour), base.Add(time.Hour), base.Add(3*time.Hour+time.Minute), 10)
		if want := instants(base, time.Hour, 2*time.Hour, 3*time.Hour); !sameInstants(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
	t.Run("long outage keeps the tail", func(t *testing.T) {
		calls := 0
		next := func(after time.Time) fp.Option[time.Time] {
			calls++
			return everyNext(time.Second)(after)
		}
		now := base.Add(365 * 24 * time.Hour)
		got := dueInstants(next, base.Add(time.Second), now, 3)
		if want := instants(now, -2*time.Second, -time.Second, 0); !sameInstants(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		if calls > 100 {
			t.Fatalf("enumerated %d instants for a tail of 3", calls)
		}
	})
	t.Run("exhausted schedule", func(t *testing.T) {
		at := base.Add(time.Hour)
		once := func(after time.Time) fp.Option[time.Time] { return fp.OptionOf(at, at.After(after)) }
		got := dueInstants(once, at, base.Add(400*24*time.Hour), 2)
		if !sameInstants(got, []time.Time{at}) {
			t.Fatalf("got %v", got)
		}
	})
	t.Run("centuries", func(t *testing.T) {
		yearly := func(after time.Time) fp.Option[time.Time] {
			return fp.Some(time.Date(after.Year()+1, 1, 1, 0, 0, 0, 0, time.UTC))
		}
		first := time.Date(1700, 1, 1, 0, 0, 0, 0, time.UTC)
		got := dueInstants(yearly, first, time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC), 1)
		if want := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC); len(got) != 1 || !got[0].Equal(want) {
			t.Fatalf("got %v", got)
		}
	})
}

func TestParseSchedule(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 7, 8, 0, 0, 0, ny)
	for _, tc := range []struct {
		text string
		want []time.Time
	}{
		{"0 9 * * MON-FRI", []time.Time{base.Add(time.Hour), base.Add(25 * time.Hour)}},
		{"@daily", []time.Time{base.Add(16 * time.Hour)}},
		{"@every 90m", []time.Time{base.Truncate(90 * time.Minute).Add(90 * time.Minute)}},
		{"@every   1h", []time.Time{base.Add(time.Hour)}},
		{"@once 2026-12-07T09:30:00-05:00", []time.Time{base.Add(90 * time.Minute), {}}},
		{"0 9 * * *; 30 16 * * *", []time.Time{base.Add(time.Hour), base.Add(8*time.Hour + 30*time.Minute), base.Add(25 * time.Hour)}},
		{"0 9 * * *;0 9 * * MON", []time.Time{base.Add(time.Hour), base.Add(25 * time.Hour)}},
		{"@once 2026-01-01T00:00:00Z; @once 2026-12-07T10:00:00-05:00", []time.Time{base.Add(2 * time.Hour), {}}},
	} {
		t.Run(tc.text, func(t *testing.T) {
			rule, err := ParseSchedule(tc.text)
			if err != nil {
				t.Fatal(err)
			}
			at := base
			for i, want := range tc.want {
				at = rule.Next(at)
				if !at.Equal(want) {
					t.Fatalf("Next #%d = %v, want %v", i, at, want)
				}
				if at.IsZero() {
					break
				}
			}
		})
	}
	for _, bad := range []string{"", ";", "@every", "@every 0s", "@every -1m", "@every soon", "@once", "@once tomorrow", "0 9 * *", "@hourly; @bogus", "@everyday"} {
		if _, err := ParseSchedule(bad); err == nil {
			t.Errorf("ParseSchedule(%q) succeeded", bad)
		}
	}
}

// recorder collects events and the runs of jobs and handlers.
type recorder struct {
	mu      sync.Mutex
	events  []Event
	firings []Firing
	runs    []time.Time
}

func (r *recorder) observe(e Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

func (r *recorder) job(ctx context.Context) error {
	at, ok := Scheduled(ctx)
	if !ok {
		panic("no scheduled instant in the run context")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runs = append(r.runs, at)
	return nil
}

func (r *recorder) handle(_ context.Context, f Firing) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.firings = append(r.firings, f)
	r.runs = append(r.runs, f.Scheduled)
	return nil
}

func (r *recorder) outcomes() map[Outcome]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	counts := map[Outcome]int{}
	for _, e := range r.events {
		counts[e.Outcome]++
	}
	return counts
}

func (r *recorder) event(i int) Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.events[i]
}

func (r *recorder) allFirings() []Firing {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.firings)
}

func (r *recorder) ran() []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.runs)
}

func (r *recorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events, r.firings, r.runs = nil, nil, nil
}

func TestDurableJobCatchUp(t *testing.T) {
	h := time.Hour
	for _, tc := range []struct {
		name   string
		policy CatchUp
		want   []time.Duration // Offsets of the caught-up runs from the start.
	}{
		{"skip", CatchUp{}, nil},
		{"once", CatchUp{Missed: FireOnce}, []time.Duration{5 * h}},
		{"each", CatchUp{Missed: FireEach}, []time.Duration{2 * h, 3 * h, 4 * h, 5 * h}},
		{"each capped", CatchUp{Missed: FireEach, Limit: 3}, []time.Duration{3 * h, 4 * h, 5 * h}},
		{"each within", CatchUp{Missed: FireEach, Within: 2 * h}, []time.Duration{4 * h, 5 * h}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var store MemoryStore
				var rec recorder
				job := Job{Name: "report", Schedule: Every(h), Run: rec.job, Durable: true, CatchUp: tc.policy}
				first := &Scheduler{Location: time.UTC, Store: &store, Observe: rec.observe}
				first.Add(job)
				startScheduler(t, first)
				defer first.Close()
				// A first start records its baseline and replays nothing.
				if last, _ := store.LastFired(t.Context(), "report"); !last.Equal(start) {
					t.Fatalf("baseline = %v, want %v", last, start)
				}
				waitForTick(90 * time.Minute)
				if got := rec.ran(); !sameInstants(got, instants(start, h)) {
					t.Fatalf("runs before the restart = %v", got)
				}
				first.Close()
				rec.reset()

				waitForTick(4 * h) // Down through 02:00, 03:00, 04:00 and 05:00.
				second := &Scheduler{Location: time.UTC, Store: &store, Observe: rec.observe}
				second.Add(job)
				startScheduler(t, second)
				defer second.Close()
				if got := rec.ran(); !sameInstants(got, instants(start, tc.want...)) {
					t.Fatalf("caught-up runs = %v, want offsets %v", got, tc.want)
				}
				waitForTick(30 * time.Minute)
				if got := rec.ran(); len(got) != len(tc.want)+1 || !got[len(got)-1].Equal(start.Add(6*h)) {
					t.Fatalf("runs after resuming = %v", got)
				}
				if last, _ := store.LastFired(t.Context(), "report"); !last.Equal(start.Add(6 * h)) {
					t.Fatalf("last fired = %v", last)
				}
				second.Close()
			})
		})
	}
}

func TestDurableJobQuickRestartKeepsTheCurrentOccurrence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var store MemoryStore
		var rec recorder
		job := Job{Name: "sync", Schedule: Every(time.Hour), Run: rec.job, Durable: true}
		if _, err := store.RecordFired(t.Context(), "sync", start); err != nil {
			t.Fatal(err)
		}
		waitForTick(time.Hour + 30*time.Second)
		s := &Scheduler{Store: &store}
		s.Add(job)
		startScheduler(t, s)
		defer s.Close()
		if got := rec.ran(); !sameInstants(got, instants(start, time.Hour)) {
			t.Fatalf("runs = %v", got)
		}
		s.Close()
	})
}

func TestDurableJobLateWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var rec recorder
		sleepy := true
		rule := schedulerRule(func(after time.Time) time.Time {
			if sleepy && after.Equal(start) {
				// Delay the loop past several occurrences, as a suspended
				// machine would.
				sleepy = false
				time.Sleep(3*time.Hour + 30*time.Minute)
			}
			return after.Truncate(time.Hour).Add(time.Hour)
		})
		s := &Scheduler{Store: &MemoryStore{}, Observe: rec.observe}
		s.Add(Job{Name: "late", Schedule: rule, Run: rec.job, Durable: true, CatchUp: CatchUp{Missed: FireEach, Limit: 2}})
		startScheduler(t, s)
		defer s.Close()
		waitForTick(3*time.Hour + 30*time.Minute)
		if got := rec.ran(); !sameInstants(got, instants(start, 2*time.Hour, 3*time.Hour)) {
			t.Fatalf("runs = %v", got)
		}
		s.Close()
	})
}

func TestDurableJobRunsOnceAcrossReplicas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var store MemoryStore
		var rec recorder
		replicas := make([]*Scheduler, 3)
		for i := range replicas {
			replicas[i] = &Scheduler{Store: &store, Observe: rec.observe, Claimer: &MemoryClaimer{}}
			replicas[i].Add(Job{Name: "settle", Schedule: Every(time.Hour), Run: rec.job, Durable: true})
			startScheduler(t, replicas[i])
			defer replicas[i].Close()
		}
		waitForTick(3*time.Hour + time.Minute)
		if got := rec.ran(); !sameInstants(got, instants(start, time.Hour, 2*time.Hour, 3*time.Hour)) {
			t.Fatalf("runs = %v", got)
		}
		if got := rec.outcomes(); got[Succeeded] != 3 || got[ClaimedElsewhere] != 6 {
			t.Fatalf("outcomes = %v", got)
		}
		for _, s := range replicas {
			s.Close()
		}
	})
}

// faultyStore fails the operations named in fail.
type faultyStore struct {
	MemoryStore
	mu   sync.Mutex
	fail map[string]error
	hook func(op string)
}

func (f *faultyStore) err(op string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.hook != nil {
		f.hook(op)
	}
	return f.fail[op]
}

func (f *faultyStore) set(op string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail == nil {
		f.fail = map[string]error{}
	}
	f.fail[op] = err
}

func (f *faultyStore) Entry(ctx context.Context, id string) (Entry, error) {
	if err := f.err("entry"); err != nil {
		return Entry{}, err
	}
	return f.MemoryStore.Entry(ctx, id)
}

func (f *faultyStore) Save(ctx context.Context, e Entry, prev Mark) (bool, error) {
	if err := f.err("save"); err != nil {
		return false, err
	}
	return f.MemoryStore.Save(ctx, e, prev)
}

func (f *faultyStore) Delete(ctx context.Context, id string) error {
	if err := f.err("delete"); err != nil {
		return err
	}
	return f.MemoryStore.Delete(ctx, id)
}

func (f *faultyStore) Due(ctx context.Context, until time.Time, handlers []string, limit int) ([]Entry, error) {
	if err := f.err("due"); err != nil {
		return nil, err
	}
	return f.MemoryStore.Due(ctx, until, handlers, limit)
}

func (f *faultyStore) Advance(ctx context.Context, prev Entry, next Mark) (bool, error) {
	if err := f.err("advance"); err != nil {
		return false, err
	}
	return f.MemoryStore.Advance(ctx, prev, next)
}

func (f *faultyStore) LastFired(ctx context.Context, job string) (time.Time, error) {
	if err := f.err("last"); err != nil {
		return time.Time{}, err
	}
	return f.MemoryStore.LastFired(ctx, job)
}

func (f *faultyStore) RecordFired(ctx context.Context, job string, at time.Time) (bool, error) {
	if err := f.err("record"); err != nil {
		return false, err
	}
	return f.MemoryStore.RecordFired(ctx, job, at)
}

func capture() (*slog.Logger, *bytes.Buffer, *sync.Mutex) {
	var buf bytes.Buffer
	var mu sync.Mutex
	return slog.New(slog.NewTextHandler(&lockedWriter{&buf, &mu}, nil)), &buf, &mu
}

type lockedWriter struct {
	buf *bytes.Buffer
	mu  *sync.Mutex
}

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func logged(buf *bytes.Buffer, mu *sync.Mutex) string {
	mu.Lock()
	defer mu.Unlock()
	return buf.String()
}

func TestDurableJobStoreFailures(t *testing.T) {
	boom := errors.New("boom")
	synctest.Test(t, func(t *testing.T) {
		store := &faultyStore{}
		store.set("last", boom)
		logger, buf, mu := capture()
		var rec recorder
		s := &Scheduler{Store: store, Logger: logger, Observe: rec.observe}
		s.Add(Job{Name: "a", Schedule: Every(time.Hour), Run: rec.job, Durable: true})
		startScheduler(t, s)
		defer s.Close()
		if !strings.Contains(logged(buf, mu), "missed occurrences are not caught up") {
			t.Fatalf("log = %s", logged(buf, mu))
		}
		store.set("record", boom)
		waitForTick(time.Hour)
		if got := rec.outcomes(); got[Failed] != 1 || len(rec.ran()) != 0 {
			t.Fatalf("outcomes = %v, runs = %v", got, rec.ran())
		}
		if e := rec.event(0); !errors.Is(e.Err, boom) || !strings.Contains(e.Err.Error(), "record: boom") {
			t.Fatalf("event = %+v", e)
		}
		s.Close()
	})
	synctest.Test(t, func(t *testing.T) {
		store := &faultyStore{}
		store.set("record", boom)
		logger, buf, mu := capture()
		s := &Scheduler{Store: store, Logger: logger}
		s.Add(Job{Name: "b", Schedule: Every(time.Hour), Run: func(context.Context) error { return nil }, Durable: true})
		startScheduler(t, s)
		defer s.Close()
		if !strings.Contains(logged(buf, mu), "recording the baseline failed") {
			t.Fatalf("log = %s", logged(buf, mu))
		}
		s.Close()
	})
	synctest.Test(t, func(t *testing.T) {
		// A catch-up that fails to record runs nothing and is logged.
		store := &faultyStore{}
		if _, err := store.RecordFired(t.Context(), "c", time.Now()); err != nil {
			t.Fatal(err)
		}
		waitForTick(3*time.Hour + 30*time.Minute)
		store.set("record", boom)
		logger, buf, mu := capture()
		s := &Scheduler{Store: store, Logger: logger}
		s.Add(Job{Name: "c", Schedule: Every(time.Hour), Run: func(context.Context) error { return nil }, Durable: true})
		startScheduler(t, s)
		defer s.Close()
		if !strings.Contains(logged(buf, mu), "tick: record failed") {
			t.Fatalf("log = %s", logged(buf, mu))
		}
		s.Close()
	})
	synctest.Test(t, func(t *testing.T) {
		// A canceled store call during a forced stop reports Canceled.
		store := &faultyStore{}
		var rec recorder
		s := &Scheduler{Store: store, Observe: rec.observe}
		calls := 0
		store.hook = func(op string) {
			if op == "record" {
				if calls++; calls == 2 { // After the baseline.
					s.cancel()
					store.fail = map[string]error{"record": context.Canceled}
				}
			}
		}
		s.Add(Job{Name: "d", Schedule: Every(time.Hour), Run: rec.job, Durable: true})
		startScheduler(t, s)
		defer s.Close()
		waitForTick(time.Hour)
		if got := rec.outcomes(); got[Canceled] != 1 {
			t.Fatalf("outcomes = %v", got)
		}
		s.Close()
	})
}

func TestStartRequiresStore(t *testing.T) {
	run := func(context.Context) error { return nil }
	var durable Scheduler
	durable.Add(Job{Name: "a", Schedule: Every(time.Hour), Run: run, Durable: true})
	if err := durable.Start(t.Context()); err == nil || !strings.Contains(err.Error(), "requires a Store") {
		t.Fatalf("Start = %v", err)
	}
	var handled Scheduler
	handled.Handle("h", Handler{Run: func(context.Context, Firing) error { return nil }})
	if err := handled.Start(t.Context()); err == nil || !strings.Contains(err.Error(), "handlers require a Store") {
		t.Fatalf("Start = %v", err)
	}
	poll := Scheduler{PollInterval: -1}
	if err := poll.Start(t.Context()); err == nil {
		t.Fatal("negative PollInterval accepted")
	}
	var plain Scheduler
	for name, call := range map[string]func() error{
		"Save":   func() error { _, err := plain.Save(t.Context(), Entry{}); return err },
		"Pause":  func() error { _, err := plain.Pause(t.Context(), "x", true); return err },
		"Remove": func() error { return plain.Remove(t.Context(), "x") },
	} {
		if err := call(); err == nil || !strings.Contains(err.Error(), "requires a Store") {
			t.Errorf("%s = %v", name, err)
		}
	}
}

func TestHandleValidation(t *testing.T) {
	run := func(context.Context, Firing) error { return nil }
	for name, call := range map[string]func(*Scheduler){
		"empty name": func(s *Scheduler) { s.Handle("", Handler{Run: run}) },
		"nil run":    func(s *Scheduler) { s.Handle("h", Handler{}) },
		"overlap":    func(s *Scheduler) { s.Handle("h", Handler{Run: run, Overlap: -1}) },
		"timeout":    func(s *Scheduler) { s.Handle("h", Handler{Run: run, Timeout: -1}) },
		"duplicate": func(s *Scheduler) {
			s.Handle("h", Handler{Run: run})
			s.Handle("h", Handler{Run: run})
		},
		"after start": func(s *Scheduler) {
			s.Store = &MemoryStore{}
			if err := s.Start(context.Background()); err != nil {
				panic(err)
			}
			defer s.Close()
			s.Handle("late", Handler{Run: run})
		},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("wanted panic")
				}
			}()
			call(&Scheduler{})
		})
	}
}
