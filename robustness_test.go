package tick

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/conc"
)

// syncBuffer collects log output written from several goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestObservePanicIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		runs := 0
		s := Scheduler{
			Logger:  slog.New(slog.NewTextHandler(&logs, nil)),
			Observe: func(Event) { panic("observer bug") },
		}
		s.Add(Job{Name: "steady", Schedule: Every(time.Second), Run: func(context.Context) error {
			runs++
			return nil
		}})
		startScheduler(t, &s)
		waitForTick(2500 * time.Millisecond)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if runs != 2 {
			t.Errorf("runs = %d, want 2 despite a panicking observer", runs)
		}
		if got := strings.Count(logs.String(), "tick: Observe panicked"); got != 2 {
			t.Errorf("logged %d observer panics, want 2:\n%s", got, logs.String())
		}
	})
}

func TestSchedulePanicStopsOnlyItsJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		calls, healthy := 0, 0
		s := Scheduler{Logger: slog.New(slog.NewTextHandler(&logs, nil))}
		s.Add(Job{Name: "faulty", Run: func(context.Context) error { return nil },
			Schedule: schedulerRule(func(after time.Time) time.Time {
				if calls++; calls > 1 {
					panic("schedule bug")
				}
				return after.Add(time.Second)
			})},
			Job{Name: "healthy", Schedule: Every(time.Second), Run: func(context.Context) error {
				healthy++
				return nil
			}})
		startScheduler(t, &s)
		waitForTick(3500 * time.Millisecond)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if healthy != 3 {
			t.Errorf("healthy job ran %d times, want 3", healthy)
		}
		if !strings.Contains(logs.String(), "tick: schedule panicked, job stopped") || !strings.Contains(logs.String(), "job=faulty") {
			t.Errorf("missing schedule panic log:\n%s", logs.String())
		}
	})
}

func TestGracefulShutdownDiscardsSlotWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		events := make(chan Event, 4)
		s := Scheduler{MaxConcurrent: 1, Observe: func(e Event) { events <- e }}
		at := time.Now().Add(time.Second)
		s.Add(Job{Name: "holder", Schedule: Once(at), Run: func(context.Context) error {
			<-release
			return nil
		}}, Job{Name: "waiter", Schedule: Once(at.Add(time.Millisecond)), Run: func(context.Context) error {
			t.Error("waiter ran after shutdown began")
			return nil
		}})
		startScheduler(t, &s)
		waitForTick(2 * time.Second)
		done := make(chan error, 1)
		go func() { done <- s.Shutdown(t.Context()) }()
		synctest.Wait()
		if len(events) != 1 {
			t.Fatalf("before the holder finished, got %d events, want the discarded waiter", len(events))
		}
		if e := <-events; e.Job != "waiter" || e.Outcome != Canceled || !e.Started.IsZero() || !errors.Is(e.Err, context.Canceled) {
			t.Fatalf("waiter event = %+v", e)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if e := <-events; e.Job != "holder" || e.Outcome != Succeeded {
			t.Fatalf("holder event = %+v", e)
		}
	})
}

func TestQueuedClaimOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		claim   func(ctx context.Context, s *Scheduler, release chan struct{}) (bool, error)
		outcome Outcome
		runs    int
	}{
		{"lost", func(context.Context, *Scheduler, chan struct{}) (bool, error) { return false, nil }, ClaimedElsewhere, 1},
		{"error", func(context.Context, *Scheduler, chan struct{}) (bool, error) { return false, errors.New("store down") }, Failed, 1},
		{"panic", func(context.Context, *Scheduler, chan struct{}) (bool, error) { panic("store bug") }, Failed, 1},
		{"active run ends during claim", func(_ context.Context, _ *Scheduler, release chan struct{}) (bool, error) {
			close(release)
			synctest.Wait()
			return true, nil
		}, Succeeded, 2},
		{"shutdown during claim", func(_ context.Context, s *Scheduler, release chan struct{}) (bool, error) {
			go s.Shutdown(context.Background())
			synctest.Wait()
			close(release)
			return true, nil
		}, Canceled, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				second := start.Add(2 * time.Second)
				release := make(chan struct{})
				events := make(chan Event, 8)
				runs := 0
				s := &Scheduler{Observe: func(e Event) { events <- e }}
				s.Claimer = claimFunc(func(ctx context.Context, key string, _ time.Time) (bool, error) {
					if key == "job@"+second.UTC().Format(time.RFC3339Nano) {
						return tc.claim(ctx, s, release)
					}
					return true, nil
				})
				s.Add(Job{Name: "job", Schedule: Every(time.Second), Overlap: Queue, Run: func(context.Context) error {
					if runs++; runs == 1 {
						<-release
					}
					return nil
				}})
				startScheduler(t, s)
				waitForTick(2500 * time.Millisecond)
				if tc.outcome != Succeeded && tc.outcome != Canceled {
					close(release)
				}
				synctest.Wait()
				s.Close()
				if runs != tc.runs {
					t.Errorf("runs = %d, want %d", runs, tc.runs)
				}
				var got *Event
				for len(events) > 0 {
					e := <-events
					if e.Scheduled.Equal(second) {
						got = &e
					}
				}
				if got == nil || got.Outcome != tc.outcome {
					t.Fatalf("second occurrence = %+v, want outcome %v", got, tc.outcome)
				}
				if tc.name == "panic" {
					if _, ok := errors.AsType[conc.Panic](got.Err); !ok {
						t.Errorf("claim panic not reported as conc.Panic: %v", got.Err)
					}
				}
			})
		})
	}
}

// TestNonAdvancingScheduleStopsItsJob checks that a Schedule returning an
// instant that is not strictly after its argument stops its job instead of
// making it fire in a busy loop.
func TestNonAdvancingScheduleStopsItsJob(t *testing.T) {
	for name, next := range map[string]func(time.Time) time.Time{
		"same instant": func(after time.Time) time.Time { return after },
		"earlier":      func(after time.Time) time.Time { return after.Truncate(time.Hour) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs syncBuffer
				runs := 0
				s := Scheduler{Logger: slog.New(slog.NewTextHandler(&logs, nil))}
				calls := 0
				s.Add(Job{Name: "stuck", Run: func(context.Context) error { runs++; return nil },
					Schedule: schedulerRule(func(after time.Time) time.Time {
						if calls++; calls == 1 {
							return after.Add(time.Second)
						}
						return next(after)
					})})
				startScheduler(t, &s)
				waitForTick(time.Hour)
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				if runs != 1 || calls != 2 {
					t.Errorf("ran %d times with %d schedule calls, want 1 and 2", runs, calls)
				}
				if !strings.Contains(logs.String(), "tick: schedule did not advance, job stopped") || !strings.Contains(logs.String(), "job=stuck") {
					t.Errorf("missing log:\n%s", logs.String())
				}
			})
		})
	}
}

// TestJobPanicLogsStackAsAttribute checks that a job's panic is logged with
// a single-line message and the stack of the goroutine that panicked as its
// own attribute.
func TestJobPanicLogsStackAsAttribute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		s := Scheduler{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
		s.Add(Job{Name: "broken", Schedule: Once(time.Now().Add(time.Second)), Run: func(context.Context) error {
			panicInJob()
			return nil
		}})
		startScheduler(t, &s)
		waitForTick(time.Second)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		var record struct {
			Msg   string
			Error struct {
				Message string
				Stack   string
			}
		}
		if err := json.Unmarshal([]byte(logs.String()), &record); err != nil {
			t.Fatalf("%v in log:\n%s", err, logs.String())
		}
		if record.Error.Message != "tick: broken: panic: job bug" {
			t.Errorf("message = %q, want a single line", record.Error.Message)
		}
		if !strings.Contains(record.Error.Stack, "panicInJob") {
			t.Errorf("stack attribute does not hold the job's stack:\n%s", record.Error.Stack)
		}
	})
}

func panicInJob() { panic("job bug") }

// TestLongWaitFiresOnTime covers the capped timer: a firing hours ahead is
// reached through several shorter waits and runs once, on time.
func TestLongWaitFiresOnTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		at := time.Now().Add(3*time.Hour + time.Second)
		var starts []time.Time
		s := Scheduler{}
		s.Add(Job{Name: "later", Schedule: Once(at), Run: func(context.Context) error {
			starts = append(starts, time.Now())
			return nil
		}})
		startScheduler(t, &s)
		waitForTick(4 * time.Hour)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if len(starts) != 1 || !starts[0].Equal(at) {
			t.Fatalf("starts = %v, want one at %v", starts, at)
		}
	})
}
