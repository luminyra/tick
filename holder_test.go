package tick

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// claimOnly hides the Holder of a MemoryClaimer.
type claimOnly struct{ c *MemoryClaimer }

func (c claimOnly) Claim(ctx context.Context, key string, expires time.Time) (bool, error) {
	return c.c.Claim(ctx, key, expires)
}

// holdFunc adds a custom Hold to a MemoryClaimer's Claim.
type holdFunc struct {
	claimOnly
	hold func(context.Context, string, time.Time) (func(context.Context) error, bool, error)
}

func (h holdFunc) Hold(ctx context.Context, job string, expires time.Time) (func(context.Context) error, bool, error) {
	return h.hold(ctx, job, expires)
}

// concurrency tracks how many runs of a job are active at once.
type concurrency struct{ active, max atomic.Int32 }

func (c *concurrency) enter() {
	n := c.active.Add(1)
	for m := c.max.Load(); n > m && !c.max.CompareAndSwap(m, n); m = c.max.Load() {
	}
}

func (c *concurrency) leave() { c.active.Add(-1) }

// TestSkipAcrossReplicas runs a job every minute that takes 90 seconds on two
// replicas sharing a Claimer.
func TestSkipAcrossReplicas(t *testing.T) {
	for _, tc := range []struct {
		name    string
		claimer func(*MemoryClaimer) Claimer
		timeout time.Duration
		wantMax int32
		warns   bool
	}{
		{"holder", func(c *MemoryClaimer) Claimer { return c }, 2 * time.Minute, 1, false},
		{"claimer without Hold", func(c *MemoryClaimer) Claimer { return claimOnly{c} }, 2 * time.Minute, 2, false},
		{"holder without Timeout", func(c *MemoryClaimer) Claimer { return c }, 0, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs syncBuffer
				var runs concurrency
				var started, overlapped atomic.Int32
				shared := &MemoryClaimer{}
				replica := func() *Scheduler {
					s := &Scheduler{
						Claimer:  tc.claimer(shared),
						Location: time.UTC,
						Logger:   slog.New(slog.NewTextHandler(&logs, nil)),
						Observe: func(e Event) {
							if e.Outcome == Overlapped {
								overlapped.Add(1)
							}
						},
					}
					s.Add(Job{Name: "report", Schedule: MustParse("* * * * *"), Overlap: Skip, Timeout: tc.timeout,
						Run: func(context.Context) error {
							started.Add(1)
							runs.enter()
							defer runs.leave()
							time.Sleep(90 * time.Second)
							return nil
						}})
					startScheduler(t, s)
					return s
				}
				a, b := replica(), replica()
				time.Sleep(10 * time.Minute)
				a.Close()
				b.Close()
				if got := runs.max.Load(); got != tc.wantMax {
					t.Errorf("at most %d runs at once, want %d", got, tc.wantMax)
				}
				if tc.wantMax == 1 && (started.Load() != 5 || overlapped.Load() == 0) {
					t.Errorf("%d runs and %d overlapped events, want a run every other minute", started.Load(), overlapped.Load())
				}
				warned := strings.Contains(logs.String(), "set Job.Timeout to hold a lease across replicas")
				if warned != tc.warns {
					t.Errorf("warned %t, want %t:\n%s", warned, tc.warns, logs.String())
				}
			})
		})
	}
}

// TestCrashedHolderLapses checks that a lease that is never released lets
// another replica run again once the job's Timeout has passed.
func TestCrashedHolderLapses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shared := &MemoryClaimer{}
		var mu sync.Mutex
		var starts []time.Time
		replica := func(crashes bool) *Scheduler {
			var claimer Claimer = shared
			if crashes {
				// This replica dies after taking its lease: it never
				// releases it.
				claimer = holdFunc{claimOnly{shared}, func(ctx context.Context, job string, expires time.Time) (func(context.Context) error, bool, error) {
					_, ok, err := shared.Hold(ctx, job, expires)
					return nil, ok, err
				}}
			}
			s := &Scheduler{Claimer: claimer, Location: time.UTC}
			s.Add(Job{Name: "settle", Schedule: MustParse("* * * * *"), Overlap: Skip, Timeout: 3 * time.Minute,
				Run: func(context.Context) error {
					mu.Lock()
					starts = append(starts, time.Now())
					mu.Unlock()
					return nil
				}})
			return s
		}
		crashed := replica(true)
		startScheduler(t, crashed)
		waitForTick(time.Until(time.Now().Truncate(time.Minute).Add(time.Minute)))
		crashed.Close()
		if len(starts) != 1 {
			t.Fatalf("the first replica ran %d times, want 1", len(starts))
		}
		first := starts[0]
		survivor := replica(false)
		startScheduler(t, survivor)
		waitForTick(5 * time.Minute)
		survivor.Close()
		if len(starts) < 2 || !starts[1].Equal(first.Add(3*time.Minute)) {
			t.Fatalf("runs at %v, want the next one when the lease lapsed at %v", starts, first.Add(3*time.Minute))
		}
	})
}

// TestLeaseReleasedAfterAnyEnd checks that the lease is released when a run
// fails, panics or times out, so the next occurrence runs at once.
func TestLeaseReleasedAfterAnyEnd(t *testing.T) {
	for name, run := range map[string]func(context.Context) error{
		"error":   func(context.Context) error { return errors.New("failed") },
		"panic":   func(context.Context) error { panic("bug") },
		"timeout": func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var runs atomic.Int32
				s := &Scheduler{Claimer: &MemoryClaimer{}, Observe: func(Event) {}}
				s.Add(Job{Name: "flaky", Schedule: Every(time.Minute), Overlap: Skip, Timeout: 50 * time.Second,
					Run: func(ctx context.Context) error {
						runs.Add(1)
						return run(ctx)
					}})
				startScheduler(t, s)
				waitForTick(3 * time.Minute)
				s.Close()
				if n := runs.Load(); n != 3 {
					t.Fatalf("ran %d times, want 3", n)
				}
			})
		})
	}
}

func TestHoldFailures(t *testing.T) {
	boom := errors.New("store down")
	for _, tc := range []struct {
		name    string
		hold    func(context.Context, string, time.Time) (func(context.Context) error, bool, error)
		outcome Outcome
		ran     bool
		logged  string
	}{
		{"hold error", func(context.Context, string, time.Time) (func(context.Context) error, bool, error) {
			return nil, false, boom
		}, Failed, false, ""},
		{"canceled hold", func(ctx context.Context, _ string, _ time.Time) (func(context.Context) error, bool, error) {
			return nil, false, context.Canceled
		}, Failed, false, ""},
		{"nil release", func(context.Context, string, time.Time) (func(context.Context) error, bool, error) {
			return nil, true, nil
		}, Succeeded, true, ""},
		{"release error", func(context.Context, string, time.Time) (func(context.Context) error, bool, error) {
			return func(context.Context) error { return boom }, true, nil
		}, Succeeded, true, "tick: releasing the job lease failed"},
		{"release panic", func(context.Context, string, time.Time) (func(context.Context) error, bool, error) {
			return func(context.Context) error { panic("release bug") }, true, nil
		}, Succeeded, true, "release bug"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs syncBuffer
				var got []Event
				ran := false
				s := &Scheduler{
					Claimer: holdFunc{claimOnly{&MemoryClaimer{}}, tc.hold},
					Logger:  slog.New(slog.NewTextHandler(&logs, nil)),
					Observe: func(e Event) { got = append(got, e) },
				}
				s.Add(Job{Name: "j", Schedule: Once(time.Now().Add(time.Second)), Overlap: Skip, Timeout: time.Minute,
					Run: func(context.Context) error { ran = true; return nil }})
				startScheduler(t, s)
				waitForTick(time.Second)
				s.Close()
				if len(got) != 1 || got[0].Outcome != tc.outcome || ran != tc.ran {
					t.Fatalf("events %+v, ran %t; want %v, ran %t", got, ran, tc.outcome, tc.ran)
				}
				if tc.outcome == Failed && !errors.Is(got[0].Err, boom) && !errors.Is(got[0].Err, context.Canceled) {
					t.Errorf("error = %v", got[0].Err)
				}
				if !strings.Contains(logs.String(), tc.logged) {
					t.Errorf("missing %q in log:\n%s", tc.logged, logs.String())
				}
			})
		})
	}
}

func TestHoldCanceledByShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got []Event
		entered := make(chan struct{})
		s := &Scheduler{Observe: func(e Event) { got = append(got, e) }}
		s.Claimer = holdFunc{claimOnly{&MemoryClaimer{}}, func(ctx context.Context, _ string, _ time.Time) (func(context.Context) error, bool, error) {
			close(entered)
			<-ctx.Done()
			return nil, false, context.Cause(ctx)
		}}
		s.Add(Job{Name: "j", Schedule: Once(time.Now().Add(time.Second)), Overlap: Skip, Timeout: time.Minute,
			Run: func(context.Context) error { return nil }})
		startScheduler(t, s)
		<-entered
		s.Close()
		if len(got) != 1 || got[0].Outcome != Canceled {
			t.Fatalf("events %+v, want one Canceled", got)
		}
	})
}

func TestMemoryClaimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c MemoryClaimer
		ctx := t.Context()
		if _, err := c.Claim(ctx, "k", time.Now()); err == nil {
			t.Error("claim at its expiry succeeded")
		}
		if won, err := c.Claim(ctx, "k", time.Now().Add(time.Minute)); !won || err != nil {
			t.Fatalf("first claim = %t, %v", won, err)
		}
		if won, _ := c.Claim(ctx, "k", time.Now().Add(time.Minute)); won {
			t.Error("second claim won")
		}
		time.Sleep(time.Minute)
		if won, _ := c.Claim(ctx, "k", time.Now().Add(time.Minute)); !won {
			t.Error("claim after expiry lost")
		}

		release, ok, err := c.Hold(ctx, "job", time.Now().Add(time.Minute))
		if !ok || err != nil {
			t.Fatalf("Hold = %t, %v", ok, err)
		}
		if _, ok, _ := c.Hold(ctx, "job", time.Now().Add(time.Minute)); ok {
			t.Error("second Hold succeeded")
		}
		time.Sleep(time.Minute)
		next, ok, _ := c.Hold(ctx, "job", time.Now().Add(time.Minute))
		if !ok {
			t.Fatal("Hold after the lease lapsed failed")
		}
		_ = release(ctx) // the lapsed lease's release must not free the new one
		if _, ok, _ := c.Hold(ctx, "job", time.Now().Add(time.Minute)); ok {
			t.Error("a stale release freed the current lease")
		}
		_ = next(ctx)
		if _, ok, _ := c.Hold(ctx, "job", time.Now().Add(time.Minute)); !ok {
			t.Error("Hold after release failed")
		}
	})
}

func TestLeaseBoundsRunDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, delay := range []time.Duration{time.Second, 11 * time.Second} {
			var expires time.Time
			var event Event
			ran := false
			j := jobLoop{ctx: t.Context(), scheduler: &Scheduler{Observe: func(e Event) { event = e }}, holder: holdFunc{hold: func(ctx context.Context, _ string, end time.Time) (func(context.Context) error, bool, error) {
				expires = end
				time.Sleep(delay)
				return nil, true, nil
			}}, job: Job{Name: "lease", Timeout: 10 * time.Second, Run: func(ctx context.Context) error {
				ran = true
				if d, ok := ctx.Deadline(); !ok || d.After(expires) {
					t.Error("run outlives lease")
				}
				return nil
			}}}
			j.execute(occurrence{scheduled: time.Now()})
			if delay > j.job.Timeout && (ran || event.Outcome != TimedOut) {
				t.Fatal("started after lease expiry", event)
			}
		}
	})
}
