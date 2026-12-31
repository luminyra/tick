package tick

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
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
	for _, bad := range []string{"", ";", "@every", "@every 0s", "@every -1m", "@every 1ns", "@every 999ms", "@every soon", "@once", "@once tomorrow", "@once 2262-04-12T00:00:00Z", "0 9 * *", "@hourly; @bogus", "@everyday"} {
		if _, err := ParseSchedule(bad); err == nil {
			t.Errorf("ParseSchedule(%q) succeeded", bad)
		}
	}
	for spec, ok := range map[string]bool{
		"@every 1s":                              true,
		strings.Repeat("@daily;", 63) + "@daily": true,
		strings.Repeat("@daily;", 64) + "@daily": false,
		"@daily" + strings.Repeat(" ", 4096):     false,
	} {
		if _, err := ParseSchedule(spec); (err == nil) != ok {
			t.Errorf("ParseSchedule of %d bytes: %v", len(spec), err)
		}
	}
}

// However dense a schedule is, and wherever it is dense, the latest instants
// are found in a bounded number of steps.
// A union for one goroutine returns what the shared one does, whichever way
// the cursor goes, also where clocks change.
func TestUnionCursor(t *testing.T) {
	zones := []string{"UTC", "America/New_York", "Australia/Lord_Howe"}
	specs := []string{
		"*/7 * * * *; 30 2 * * *; 30 1 * * SUN",
		"@every 11m; 0 0 31 2 *; 15,45 1-3 * * *",
		"0 0 29 2 *; @once 2026-03-08T07:00:00Z; 0 */5 * * *",
		"@once 2026-03-08T07:00:00Z; 0 0 31 2 *",
	}
	for _, zone := range zones {
		loc, err := time.LoadLocation(zone)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range specs {
			rule, err := ParseSchedule(spec)
			if err != nil {
				t.Fatal(err)
			}
			cursor := In(loc, rule.(union).cursor())
			rule = In(loc, rule)
			random := rand.New(rand.NewPCG(1, 2))
			for _, day := range []time.Time{
				time.Date(2026, 3, 7, 12, 0, 0, 0, loc), time.Date(2026, 4, 4, 12, 0, 0, 0, loc),
				time.Date(2026, 10, 3, 12, 0, 0, 0, loc), time.Date(2026, 10, 31, 12, 0, 0, 0, loc),
			} {
				at := day
				for range 300 {
					want, got := rule.Next(at), cursor.Next(at)
					if !got.Equal(want) {
						t.Fatalf("%s in %s after %v: %v, want %v", spec, zone, at, got, want)
					}
					if at = want; want.IsZero() || random.IntN(4) == 0 {
						at = day.Add(time.Duration(random.Int64N(int64(48 * time.Hour))))
					}
				}
			}
		}
	}
}

// Parts that never run cost their search once, not at each instant of the
// others.
func TestEntryScheduleSearchesOnce(t *testing.T) {
	calls := 0
	u := union{MustParse("* * * * * *"), scheduleFunc(func(time.Time) time.Time { calls++; return time.Time{} })}
	cursor := u.cursor()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for range 10_000 {
		at = cursor.Next(at)
	}
	if calls != 1 {
		t.Errorf("%d searches", calls)
	}
	rule, err := entrySchedule(Entry{Spec: "* * 5-9 * * *" + strings.Repeat(";0 0 31 2,4,6,9,11 *", 63)})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	started := time.Now()
	due := dueInstants(func(after time.Time) fp.Option[time.Time] {
		at := rule.Next(after)
		return fp.OptionOf(at, !at.IsZero())
	}, now.Add(-24*time.Hour), now, maxLimit+1)
	if len(due) != maxLimit+1 || !due[maxLimit].Equal(time.Date(2026, 1, 1, 9, 59, 59, 0, time.UTC)) {
		t.Errorf("%d instants, last %v", len(due), due[len(due)-1])
	}
	t.Logf("took %v", time.Since(started))
}

func TestDueInstantsDense(t *testing.T) {
	first := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		rule Schedule
		now  time.Time
		last time.Time
	}{
		{"nanoseconds", Every(1), first.Add(time.Hour), first.Add(time.Hour)},
		{"a dense month long ago", MustParse("* * * * 1 *"), first.AddDate(0, 6, 0), first.AddDate(0, 1, 0).Add(-time.Second)},
		{"the month has begun", MustParse("* * * * 1 *"), first.Add(90 * time.Second), first.Add(90 * time.Second)},
	} {
		for _, keep := range []int{1, 2, 11, 1001} {
			steps := 0
			due := dueInstants(func(after time.Time) fp.Option[time.Time] {
				steps++
				at := tc.rule.Next(after)
				return fp.OptionOf(at, !at.IsZero())
			}, first, tc.now, keep)
			if len(due) == 0 || !due[len(due)-1].Equal(tc.last) || keep <= 11 && len(due) != keep {
				t.Errorf("%s, keep %d: %d instants, last %v", tc.name, keep, len(due), due[len(due)-1:])
			}
			for i, at := range due[1:] {
				if gap := at.Sub(due[i]); gap != time.Second && gap != 1 {
					t.Fatalf("%s, keep %d: a gap of %v", tc.name, keep, gap)
				}
			}
			if steps > 500_000 {
				t.Errorf("%s, keep %d: %d steps", tc.name, keep, steps)
			}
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
		if !strings.Contains(logged(buf, mu), "tick: read the last occurrence failed") {
			t.Fatalf("log = %s", logged(buf, mu))
		}
		store.set("record", boom)
		waitForTick(time.Hour)
		if got := rec.outcomes(); got[Failed] != 1 || len(rec.ran()) != 0 {
			t.Fatalf("outcomes = %v, runs = %v", got, rec.ran())
		}
		if e := rec.event(0); !errors.Is(e.Err, boom) || !strings.Contains(e.Err.Error(), "read the last occurrence: boom") {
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
		if !strings.Contains(logged(buf, mu), "tick: record the baseline failed") {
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

// An occurrence whose record fails stays due: the job tries again until the
// Store answers, and the catch-up policy decides what then runs. Each
// occurrence is reported as failed once, however many tries it takes.
func TestDurableJobRetriesTheStore(t *testing.T) {
	const h = time.Hour
	for name, tc := range map[string]struct {
		catchUp  CatchUp
		from, to time.Duration // The outage, from the start.
		until    time.Duration // When the runs and events are read.
		runs     []time.Duration
		failed   int
	}{
		"a short outage delays the run":    {CatchUp{}, h - 5*time.Second, h + 25*time.Second, h + time.Minute, []time.Duration{h}, 1},
		"a missed run is skipped":          {CatchUp{}, h - 5*time.Second, h + 10*time.Minute, 2*h + time.Minute, []time.Duration{2 * h}, 1},
		"a missed run is caught up":        {CatchUp{Missed: FireOnce}, h - 5*time.Second, h + 10*time.Minute, h + 11*time.Minute, []time.Duration{h}, 1},
		"one run stands for several":       {CatchUp{Missed: FireOnce}, h - 5*time.Second, 3*h + 10*time.Minute, 4*h + time.Minute, []time.Duration{3 * h, 4 * h}, 3},
		"each missed run is caught up":     {CatchUp{Missed: FireEach}, h - 5*time.Second, 3*h + 10*time.Minute, 4*h + time.Minute, []time.Duration{h, 2 * h, 3 * h, 4 * h}, 3},
		"old runs are dropped":             {CatchUp{Missed: FireEach, Within: 90 * time.Minute}, h - 5*time.Second, 3*h + 10*time.Minute, 3*h + 11*time.Minute, []time.Duration{2 * h, 3 * h}, 3},
		"an outage at the start is waited": {CatchUp{Missed: FireOnce}, 0, 35 * time.Minute, h + time.Minute, []time.Duration{0, h}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &faultyStore{}
				if _, err := store.RecordFired(t.Context(), "report", time.Now()); err != nil {
					t.Fatal(err)
				}
				// An outage from the start hides an occurrence missed before it.
				start := time.Now()
				if tc.from == 0 {
					time.Sleep(h + 30*time.Minute)
					start = start.Add(h)
				}
				outage := func(err error) {
					store.set("record", err)
					store.set("last", err)
				}
				if tc.from == 0 {
					outage(errors.New("down"))
				}
				var rec recorder
				// Two replicas share the Store and the outage.
				for range 2 {
					s := &Scheduler{Store: store, Observe: rec.observe, Logger: slog.New(slog.DiscardHandler)}
					s.Add(Job{Name: "report", Schedule: Every(h), Run: rec.job, Durable: true, CatchUp: tc.catchUp})
					startScheduler(t, s)
					defer func() { _ = s.Close() }()
				}
				time.Sleep(time.Until(start.Add(tc.from)))
				outage(errors.New("down"))
				time.Sleep(time.Until(start.Add(tc.to)))
				outage(nil)
				time.Sleep(time.Until(start.Add(tc.until)))
				synctest.Wait()
				if got := rec.ran(); !sameInstants(got, instants(start, tc.runs...)) {
					t.Errorf("runs = %v, want %v after %v", got, tc.runs, start)
				}
				if got := rec.outcomes(); got[Failed] != 2*tc.failed {
					t.Errorf("outcomes = %v, want %d failed on each replica", got, tc.failed)
				}
			})
		})
	}
}

// A record that the Store kept, though the call failed, is not run twice.
func TestDurableJobRecordOfUnknownOutcome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &faultyStore{}
		var rec recorder
		calls := 0
		store.hook = func(op string) {
			if op == "record" {
				if calls++; calls == 2 { // After the baseline.
					if _, err := store.MemoryStore.RecordFired(t.Context(), "a", time.Now()); err != nil {
						t.Error(err)
					}
					store.fail = map[string]error{"record": errors.New("connection lost")}
				} else {
					store.fail = nil
				}
			}
		}
		s := &Scheduler{Store: store, Observe: rec.observe}
		s.Add(Job{Name: "a", Schedule: Every(time.Hour), Run: rec.job, Durable: true})
		startScheduler(t, s)
		defer func() { _ = s.Close() }()
		waitForTick(time.Hour + time.Minute)
		if got := rec.outcomes(); got[Failed] != 1 || got[ClaimedElsewhere] != 1 || len(rec.ran()) != 0 {
			t.Fatalf("outcomes = %v, runs = %v", got, rec.ran())
		}
	})
}

// Shutdown does not wait for the Store to come back.
func TestDurableJobStopsDuringAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &faultyStore{}
		store.set("last", errors.New("down"))
		s := &Scheduler{Store: store, Logger: slog.New(slog.DiscardHandler)}
		s.Add(Job{Name: "a", Schedule: Every(time.Hour), Run: func(context.Context) error { return nil }, Durable: true})
		startScheduler(t, s)
		waitForTick(3 * time.Hour)
		at := time.Now()
		if err := s.Shutdown(t.Context()); err != nil || time.Since(at) != 0 {
			t.Fatal(time.Since(at), err)
		}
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
