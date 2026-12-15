package tick

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type schedulerRule func(time.Time) time.Time

func (rule schedulerRule) Next(after time.Time) time.Time { return rule(after) }

func startScheduler(t *testing.T, s *Scheduler) {
	t.Helper()
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
}

func waitForTick(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func TestSchedulerFiringTimes(t *testing.T) {
	// Delay the first Next calculation to make the first timer due before
	// its loop can receive it. The timer itself always uses the real API.
	for _, tc := range []struct {
		name        string
		startupLag  time.Duration
		secondAfter time.Duration
	}{
		{"late wake preserves phase", 13 * time.Second, 20 * time.Second},
		{"several missed firings coalesce", 35 * time.Second, 45 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				loc := time.FixedZone("job-zone", 6*3600)
				rule := schedulerRule(func(after time.Time) time.Time {
					if after.Location() != loc {
						t.Errorf("Next location = %v, want %v", after.Location(), loc)
					}
					if after.Equal(start) {
						time.Sleep(tc.startupLag)
					}
					return after.Add(10 * time.Second)
				})
				events := make(chan Event, 4)
				s := Scheduler{Location: loc, Observe: func(e Event) { events <- e }}
				s.Add(Job{Name: "cadence", Schedule: rule, Run: func(context.Context) error { return nil }})
				startScheduler(t, &s)
				waitForTick(tc.startupLag)
				if len(events) != 1 {
					t.Fatalf("at delayed wake, got %d events, want 1", len(events))
				}
				if first := <-events; !first.Scheduled.Equal(start.Add(10*time.Second)) || !first.Started.Equal(time.Now()) {
					t.Fatalf("at delayed wake, event = %+v", first)
				}
				waitForTick(tc.secondAfter - tc.startupLag)
				if len(events) != 1 {
					t.Fatalf("at second firing, got %d events, want 1", len(events))
				}
				if second := <-events; !second.Scheduled.Equal(start.Add(tc.secondAfter)) {
					t.Fatalf("at second firing, event = %+v", second)
				}
				s.Close()
			})
		})
	}
}

func TestSchedulerOverlap(t *testing.T) {
	for _, tc := range []struct {
		name           string
		policy         Overlap
		started        int
		wantSkipped    []time.Duration
		wantAfterDrain int
	}{
		{"skip", Skip, 1, []time.Duration{2 * time.Second, 3 * time.Second}, 1},
		{"queue", Queue, 1, []time.Duration{3 * time.Second}, 2},
		{"concurrent", Concurrent, 3, nil, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				entered := make(chan struct{}, 4)
				release := make(chan struct{})
				events := make(chan Event, 4)
				s := Scheduler{Observe: func(e Event) { events <- e }}
				s.Add(Job{Name: "slow", Schedule: Every(time.Second), Overlap: tc.policy, Run: func(context.Context) error {
					entered <- struct{}{}
					<-release
					return nil
				}})
				startScheduler(t, &s)
				waitForTick(3 * time.Second)
				if len(entered) != tc.started {
					t.Fatalf("started = %d, want %d", len(entered), tc.started)
				}
				var skipped []time.Duration
				for len(events) > 0 {
					e := <-events
					if e.Outcome != Overlapped || e.Job != "slow" || !e.Started.IsZero() {
						t.Fatalf("skipped event = %+v", e)
					}
					skipped = append(skipped, e.Scheduled.Sub(start))
				}
				if !slices.Equal(skipped, tc.wantSkipped) {
					t.Fatalf("skipped at %v, want %v", skipped, tc.wantSkipped)
				}
				close(release)
				synctest.Wait()
				if len(entered) != tc.wantAfterDrain {
					t.Fatalf("started after drain = %d, want %d", len(entered), tc.wantAfterDrain)
				}
				if tc.policy == Queue {
					<-events // Completion of the first run is observed before handoff.
					e := <-events
					if !e.Scheduled.Equal(start.Add(2*time.Second)) || !e.Started.Equal(time.Now()) {
						t.Fatalf("queued event = %+v", e)
					}
				}
				s.Close()
			})
		})
	}
}

func TestSchedulerMaxConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan string, 3)
		release := make(chan struct{})
		s := Scheduler{MaxConcurrent: 2}
		for _, name := range []string{"a", "b", "c"} {
			s.Add(Job{Name: name, Schedule: Once(time.Now().Add(time.Second)), Run: func(context.Context) error {
				entered <- name
				<-release
				return nil
			}})
		}
		startScheduler(t, &s)
		waitForTick(time.Second)
		if len(entered) != 2 {
			t.Fatalf("simultaneous runs = %d, want 2", len(entered))
		}
		release <- struct{}{}
		synctest.Wait()
		if len(entered) != 3 {
			t.Fatalf("started after releasing one slot = %d, want 3", len(entered))
		}
		close(release)
		s.Shutdown(t.Context())
	})
}

func TestSchedulerWaitAndStartupContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type ctxKey struct{}
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), ctxKey{}, "startup"))
		s := Scheduler{}
		done := make(chan error, 1)
		go func() { done <- s.Wait() }()
		synctest.Wait()
		called := false
		s.Add(Job{Name: "once", Schedule: Once(time.Now().Add(time.Minute)), Run: func(ctx context.Context) error {
			called = true
			if ctx.Err() != nil || ctx.Value(ctxKey{}) != "startup" {
				t.Errorf("job context: err=%v, value=%v", ctx.Err(), ctx.Value(ctxKey{}))
			}
			return nil
		}})
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()
		waitForTick(2 * time.Minute)
		if !called || len(done) != 0 {
			t.Fatalf("exhausted schedule: called=%t, Wait returned=%t", called, len(done) != 0)
		}
		if err := s.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestSchedulerGracefulShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := 0
		release := make(chan struct{})
		events := make(chan Event, 3)
		s := Scheduler{Observe: func(e Event) { events <- e }}
		s.Add(Job{Name: "queue", Schedule: Every(time.Second), Overlap: Queue, Run: func(ctx context.Context) error {
			entered++
			<-release
			return ctx.Err()
		}})
		startScheduler(t, &s)
		waitForTick(2 * time.Second)
		done := make(chan error, 1)
		go func() { done <- s.Shutdown(t.Context()) }()
		waitForTick(time.Minute)
		if len(done) != 0 || len(events) != 0 {
			t.Fatalf("while draining: shutdown returned=%t, events=%d", len(done) != 0, len(events))
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if entered != 1 || len(events) != 2 {
			t.Fatalf("after drain: runs=%d, events=%d", entered, len(events))
		}
		first, queued := <-events, <-events
		if first.Outcome != Succeeded || queued.Outcome != Canceled || !errors.Is(queued.Err, context.Canceled) {
			t.Fatalf("completed events = %+v, %+v", first, queued)
		}
	})
}

func TestSchedulerShutdownDeadlineThenClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cleanup := make(chan struct{})
		canceled := false
		s := Scheduler{Observe: func(Event) {}}
		s.Add(Job{Name: "cleanup", Schedule: Once(time.Now().Add(time.Second)), Run: func(ctx context.Context) error {
			<-ctx.Done()
			canceled = true
			<-cleanup
			return ctx.Err()
		}})
		startScheduler(t, &s)
		waitForTick(time.Second)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := s.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown = %v", err)
		}
		closed := make(chan error, 1)
		go func() { closed <- s.Close() }()
		synctest.Wait()
		if !canceled || len(closed) != 0 {
			t.Fatalf("before cleanup: canceled=%t, Close returned=%t", canceled, len(closed) != 0)
		}
		close(cleanup)
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		if err := s.Wait(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSchedulerRun(t *testing.T) {
	for _, externalStop := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			s := Scheduler{}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- s.Run(ctx) }()
			synctest.Wait()
			if externalStop {
				s.Close()
			} else {
				cancel()
			}
			if err := <-done; err != nil {
				t.Fatalf("externalStop=%t: Run = %v", externalStop, err)
			}
			if err := s.Run(t.Context()); err == nil {
				t.Fatal("second Run succeeded")
			}
		})
	}
}

// TestRunShutdownTimeout checks that ShutdownTimeout bounds the drain Run
// performs when its context ends, and then cancels the active run.
func TestRunShutdownTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stopped := make(chan time.Time, 1)
		s := Scheduler{ShutdownTimeout: 5 * time.Second}
		s.Add(Job{Name: "stubborn", Schedule: Once(time.Now().Add(time.Second)), Run: func(ctx context.Context) error {
			<-ctx.Done() // only a forced stop ends it
			stopped <- time.Now()
			return ctx.Err()
		}})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		waitForTick(2 * time.Second)
		begin := time.Now()
		cancel()
		if err := <-done; !errors.Is(err, context.DeadlineExceeded) || time.Since(begin) != 5*time.Second {
			t.Fatalf("Run = %v after %v, want DeadlineExceeded after 5s", err, time.Since(begin))
		}
		if at := <-stopped; !at.Equal(begin.Add(5 * time.Second)) {
			t.Fatalf("the run was canceled at %v, want when the timeout elapsed", at)
		}
		if err := s.Wait(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSchedulerValidation(t *testing.T) {
	valid := Job{Name: "valid", Schedule: Every(time.Second), Run: func(context.Context) error { return nil }}
	panics := func(fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Error("wanted panic")
			}
		}()
		fn()
	}
	for _, bad := range []Job{
		{Run: valid.Run, Schedule: valid.Schedule},
		{Name: "bad", Run: valid.Run},
		{Name: "bad", Run: valid.Run, Schedule: (*Spec)(nil)},
		{Name: "bad", Run: valid.Run, Schedule: &Spec{}}, // a configuration field never set
		{Name: "bad", Run: valid.Run, Schedule: schedulerRule(nil)},
		{Name: "bad", Schedule: valid.Schedule},
		{Name: "bad", Schedule: valid.Schedule, Run: valid.Run, Overlap: Concurrent + 1},
		{Name: "bad", Schedule: valid.Schedule, Run: valid.Run, Timeout: -1},
		{Name: "bad", Schedule: valid.Schedule, Run: valid.Run, Durable: true, CatchUp: CatchUp{Limit: -1}},
		valid,
	} {
		var s Scheduler
		panics(func() { s.Add(valid, bad) })
		s.Add(valid) // The failed batch left the scheduler intact.
		panics(func() { s.Add(valid) })
	}
	var s Scheduler
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start(canceled) = %v", err)
	}
	s.MaxConcurrent = -1
	if err := s.Start(t.Context()); err == nil || !strings.Contains(err.Error(), "negative MaxConcurrent") {
		t.Fatalf("Start with a negative MaxConcurrent = %v", err)
	}
	s.MaxConcurrent = 0
	s.Close()
	panics(func() { s.Add(valid) })
	if err := s.Start(t.Context()); err == nil {
		t.Fatal("Start after Close succeeded")
	}
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown after Close = %v", err)
	}
}

func TestSchedulerCloseRacingWithFiring(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		releaseNext := make(chan struct{})
		releaseRun := make(chan struct{})
		interrupted := make(chan struct{})
		rule := schedulerRule(func(after time.Time) time.Time {
			if after.Equal(start) {
				return after.Add(time.Second)
			}
			// Hold the loop between receiving the timer and dispatching a run.
			<-releaseNext
			return time.Time{}
		})
		s := Scheduler{Observe: func(Event) {}}
		unexpected := func(context.Context) error {
			t.Error("started work after stop or on an exhausted schedule")
			return nil
		}
		s.Add(
			Job{Name: "due", Schedule: rule, Run: unexpected},
			Job{Name: "exhausted", Schedule: Once(start), Run: unexpected},
			Job{Name: "active", Schedule: Once(start.Add(time.Millisecond)), Run: func(ctx context.Context) error {
				<-ctx.Done()
				close(interrupted)
				<-releaseRun
				return ctx.Err()
			}},
		)
		startScheduler(t, &s)
		waitForTick(time.Second)
		done := make(chan error, 1)
		go func() { done <- s.Close() }()
		<-interrupted
		close(releaseNext)
		synctest.Wait()
		if len(done) > 0 {
			t.Fatal("Close returned before active run finished")
		}
		close(releaseRun)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
