package tick

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
)

type claimFunc func(context.Context, string, time.Time) (bool, error)

func (f claimFunc) Claim(ctx context.Context, key string, expires time.Time) (bool, error) {
	return f(ctx, key, expires)
}

func checkRunError(t *testing.T, event Event) {
	t.Helper()
	failure, ok := errs.From(event.Err)
	if !ok || len(slices.Collect(failure.Stack())) == 0 {
		t.Fatalf("want structured error with stack, got %v", event.Err)
	}
	attrs := failure.Attrs()
	if !slices.ContainsFunc(attrs, slog.String("job", event.Job).Equal) ||
		!slices.ContainsFunc(attrs, slog.Time("scheduled", event.Scheduled).Equal) {
		t.Errorf("error missing job or scheduled metadata: %v", attrs)
	}
}

func TestRunErrors(t *testing.T) {
	businessErr := errors.New("bad input")
	for _, tt := range []struct {
		name    string
		run     func(context.Context) error
		claimer Claimer
		outcome Outcome
		cause   error
	}{
		{name: "job error", run: func(context.Context) error { return businessErr }, outcome: Failed, cause: businessErr},
		{name: "nested timeout", run: func(context.Context) error { return resil.ErrTimeout }, outcome: Failed, cause: resil.ErrTimeout},
		{name: "job panic", run: func(context.Context) error { panic("oops") }, outcome: Failed},
		{name: "job Goexit", run: func(context.Context) error { runtime.Goexit(); return nil }, outcome: Failed, cause: conc.ErrGoexit},
		{name: "claim error", claimer: claimFunc(func(context.Context, string, time.Time) (bool, error) { return true, businessErr }), outcome: Failed, cause: businessErr},
		{name: "timeout", run: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, outcome: TimedOut, cause: resil.ErrTimeout},
		{name: "cleanup returns nil", run: func(ctx context.Context) error { <-ctx.Done(); return nil }, outcome: TimedOut, cause: resil.ErrTimeout},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var event Event
				count := 0
				s := Scheduler{Claimer: tt.claimer, MaxConcurrent: 1, Observe: func(e Event) { event = e; count++ }}
				scheduled := time.Now().Add(time.Second)
				run := tt.run
				if run == nil {
					run = func(context.Context) error { t.Error("job called after claim error"); return nil }
				}
				s.Add(Job{Name: "test", Schedule: Once(scheduled), Run: run, Timeout: time.Second})
				if err := s.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
				time.Sleep(3 * time.Second)
				if err := s.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
				if count != 1 || event.Outcome != tt.outcome || event.Job != "test" || !event.Scheduled.Equal(scheduled) {
					t.Fatalf("got %d events, last %+v", count, event)
				}
				checkRunError(t, event)
				if tt.cause != nil && !errors.Is(event.Err, tt.cause) {
					t.Errorf("error %v did not wrap %v", event.Err, tt.cause)
				}
				if tt.name == "job panic" {
					p, ok := errors.AsType[conc.Panic](event.Err)
					if !ok || p.Value != "oops" || !strings.Contains(p.Stack, "TestRunErrors") {
						t.Errorf("missing original panic and stack: %v", event.Err)
					}
				}
				if tt.claimer != nil {
					if !event.Started.IsZero() {
						t.Errorf("claim failed but Started = %v", event.Started)
					}
				} else if !event.Started.Equal(scheduled) {
					t.Errorf("Started = %v, want %v", event.Started, scheduled)
				}
				if tt.outcome == TimedOut && (event.Duration != time.Second || !errors.Is(event.Err, context.DeadlineExceeded)) {
					t.Errorf("timeout event = %+v", event)
				}
			})
		})
	}
}

func TestCloseCancelsRunBeforeTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var event Event
		s := Scheduler{Observe: func(e Event) { event = e }}
		s.Add(Job{Name: "close", Schedule: Once(time.Now().Add(time.Second)), Timeout: time.Hour, Run: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}})
		if err := s.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if event.Outcome != Canceled || !errors.Is(event.Err, context.Canceled) || errors.Is(event.Err, resil.ErrTimeout) {
			t.Fatalf("close result: %+v", event)
		}
		if event.Duration != time.Second {
			t.Errorf("duration %s, want 1s", event.Duration)
		}
		checkRunError(t, event)
	})
}

func TestClaimBeforeAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		slots := conc.NewSemaphore(1)
		if err := slots.Acquire(ctx, 1); err != nil {
			t.Fatal(err)
		}
		defer slots.Release(1)
		scheduled := time.Now()
		next := scheduled.Add(5 * time.Second)
		s := Scheduler{}
		var event Event
		s.Observe = func(e Event) { event = e }
		claimed := false
		s.Claimer = claimFunc(func(_ context.Context, key string, expires time.Time) (bool, error) {
			claimed = true
			if key != "waiting@"+scheduled.UTC().Format(time.RFC3339Nano) || !expires.Equal(next) {
				t.Errorf("claim (%q, %v) for (%v, %v)", key, expires, scheduled, next)
			}
			return true, nil
		})
		job := Job{Name: "waiting", Run: func(context.Context) error { t.Error("ran without a slot"); return nil }}
		loop := jobLoop{ctx: ctx, admit: ctx, job: job, scheduler: &s, slots: slots}
		go loop.execute(occurrence{scheduled: scheduled, next: next})
		synctest.Wait()
		if !claimed {
			t.Fatal("semaphore wait prevented claim")
		}
		cancel()
		synctest.Wait()
		if event.Outcome != Canceled || !event.Started.IsZero() || !errors.Is(event.Err, context.Canceled) {
			t.Fatalf("canceled admission: %+v", event)
		}
	})
}

func TestTimeoutBeforeClosePreservesCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cleanup := make(chan struct{})
		var result Event
		s := Scheduler{Observe: func(e Event) { result = e }}
		s.Add(Job{Name: "cleanup", Schedule: Once(time.Now().Add(time.Second)), Timeout: time.Second, Run: func(ctx context.Context) error {
			<-ctx.Done()
			<-cleanup
			return ctx.Err()
		}})
		if err := s.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		go s.Close()
		synctest.Wait()
		close(cleanup)
		if err := s.Wait(); err != nil {
			t.Fatal(err)
		}
		if result.Outcome != TimedOut || !errors.Is(result.Err, resil.ErrTimeout) || !errors.Is(result.Err, context.DeadlineExceeded) {
			t.Errorf("timeout during cleanup: %+v", result)
		}
	})
}

func TestCancelDuringClaim(t *testing.T) {
	for _, alreadyCanceled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		if alreadyCanceled {
			cancel()
		}
		claimed := false
		s := Scheduler{Claimer: claimFunc(func(context.Context, string, time.Time) (bool, error) {
			claimed = true
			cancel()
			return true, nil
		})}
		var result Event
		s.Observe = func(e Event) { result = e }
		job := Job{Name: "canceled", Run: func(context.Context) error { t.Error("ran after cancellation"); return nil }}
		loop := jobLoop{ctx: ctx, job: job, scheduler: &s}
		loop.execute(occurrence{scheduled: time.Now()})
		cancel()
		if claimed == alreadyCanceled || result.Outcome != Canceled || !errors.Is(result.Err, context.Canceled) {
			t.Errorf("already canceled %t, claimed %t, event %+v", alreadyCanceled, claimed, result)
		}
	}
}

func TestReplicaClaimsSurviveCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// All replicas agree on the occurrence. Delay the third replica's
		// arrival at the store to simulate a clock lagging behind the winner.
		at := time.Now().In(time.FixedZone("SGT", 8*3600)).Add(500 * time.Millisecond)
		key := "report@" + at.UTC().Format(time.RFC3339Nano)
		var mu sync.Mutex
		store := map[string]time.Time{}
		var calls, lateCalls atomic.Int32
		events := make(chan Event, 3)
		for i := range 3 {
			s := &Scheduler{Observe: func(e Event) { events <- e }}
			s.Claimer = claimFunc(func(_ context.Context, gotKey string, expires time.Time) (bool, error) {
				if i == 2 {
					time.Sleep(time.Second)
					if calls.Load() == 1 {
						lateCalls.Add(1)
					}
				}
				if gotKey != key || !expires.Equal(at.Add(24*time.Hour)) {
					t.Errorf("claim(%q, %v) for %v", gotKey, expires, at)
				}
				mu.Lock()
				defer mu.Unlock()
				if time.Now().Before(store[gotKey]) {
					return false, nil
				}
				store[gotKey] = expires
				return true, nil
			})
			s.Add(Job{Name: "report", Schedule: Once(at), Run: func(context.Context) error { calls.Add(1); return nil }})
			if err := s.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			defer s.Close()
		}
		var won, lost int
		for range 3 {
			e := <-events
			switch e.Outcome {
			case Succeeded:
				won++
			case ClaimedElsewhere:
				lost++
				if !e.Started.IsZero() || e.Duration != 0 || e.Err != nil {
					t.Errorf("claimed elsewhere: %+v", e)
				}
			default:
				t.Fatalf("unexpected outcome: %+v", e)
			}
		}
		if won != 1 || lost != 2 || calls.Load() != 1 || lateCalls.Load() != 1 {
			t.Errorf("won %d, lost %d, ran %d, arrived after winner %d", won, lost, calls.Load(), lateCalls.Load())
		}
	})
}

// attrHandler adds LogAttrs to each record, as obs.NewHandler does.
type attrHandler struct{ slog.Handler }

func (h attrHandler) Handle(ctx context.Context, r slog.Record) error {
	r.AddAttrs(LogAttrs(ctx)...)
	return h.Handler.Handle(ctx, r)
}

func TestContextLogAttrs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if got := LogAttrs(t.Context()); got != nil {
			t.Errorf("attrs outside a job = %v", got)
		}
		var buf bytes.Buffer
		log := slog.New(attrHandler{slog.NewJSONHandler(&buf, nil)})
		at := time.Now().Add(time.Second)
		s := Scheduler{}
		s.Add(Job{Name: "invoice", Schedule: Once(at), Run: func(ctx context.Context) error {
			log.InfoContext(ctx, "issued")
			return nil
		}})
		if err := s.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		var record map[string]any
		if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		wantScheduled := at.UTC().Format(time.RFC3339Nano)
		scheduled, err := time.Parse(time.RFC3339Nano, record["scheduled"].(string))
		if err != nil || !scheduled.Equal(at) || record["job"] != "invoice" ||
			record["run"] != "invoice@"+wantScheduled || record["msg"] != "issued" {
			t.Errorf("log record: %v", record)
		}
	})
}

func TestDefaultObservation(t *testing.T) {
	var explicit, fallback bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&explicit, nil))
	restore := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&fallback, nil)))
	defer slog.SetDefault(restore)
	for _, tc := range []struct {
		logger *slog.Logger
		buf    *bytes.Buffer
	}{
		{log, &explicit},
		{nil, &fallback},
	} {
		s := Scheduler{Logger: tc.logger}
		event := Event{Job: "logged", Scheduled: time.Now()}
		s.observe(event)
		event.Outcome, event.Err = Failed, errors.New("could not run")
		s.observe(event)
		var line map[string]any
		if err := json.Unmarshal(tc.buf.Bytes(), &line); err != nil {
			t.Fatal(err)
		}
		if line["level"] != "ERROR" || line["job"] != "logged" || line["error"] == nil {
			t.Errorf("log record: %v", line)
		}
		tc.buf.Reset()
		observed := false
		s.Observe = func(Event) { observed = true }
		s.observe(event)
		if !observed || tc.buf.Len() != 0 {
			t.Error("failed to route event exclusively to Observe")
		}
	}
}
