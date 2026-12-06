package tick

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
)

// Timeout.Do checks its parent's Err after the operation returns. Hold that
// check until the child's deadline fires to reproduce a preemption at precisely
// that point, without relying on the CPU catching a race in a short deadline.
type timeoutResultBarrier struct {
	context.Context
	deadline <-chan struct{}
}

func (b *timeoutResultBarrier) Err() error {
	if b.deadline != nil {
		<-b.deadline
	}
	return b.Context.Err()
}

func TestTimeoutFiresBetweenRunAndResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent := &timeoutResultBarrier{Context: context.Background()}
		opErr := errors.New("operation failed")
		job := Job{Name: "deadline", Timeout: time.Second, Run: func(ctx context.Context) error {
			parent.deadline = ctx.Done()
			return opErr
		}}
		var result Event
		s := Scheduler{Observe: func(e Event) { result = e }}
		loop := jobLoop{ctx: parent, job: job, scheduler: &s}
		loop.execute(occurrence{scheduled: time.Now()})
		if result.Outcome != TimedOut || !errors.Is(result.Err, resil.ErrTimeout) || !errors.Is(result.Err, opErr) {
			t.Fatalf("deadline during result processing: %+v", result)
		}
	})
}

func TestCloseWhileClaiming(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			entered := make(chan struct{})
			storeErr := errors.New("store unavailable")
			var result Event
			s := Scheduler{
				Observe: func(e Event) { result = e },
				Claimer: claimFunc(func(ctx context.Context, _ string, _ time.Time) (bool, error) {
					close(entered)
					<-ctx.Done()
					if canceled {
						return false, fmt.Errorf("store request: %w", ctx.Err())
					}
					return false, storeErr
				}),
			}
			s.Add(Job{Name: "closing", Schedule: Once(time.Now().Add(time.Second)), Run: func(context.Context) error {
				t.Error("ran after claim error")
				return nil
			}})
			if err := s.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			<-entered
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			want, cause := Failed, storeErr
			if canceled {
				want, cause = Canceled, context.Canceled
			}
			if result.Outcome != want || !errors.Is(result.Err, cause) || !result.Started.IsZero() {
				t.Fatalf("Close during Claim, canceled=%t: %+v", canceled, result)
			}
		})
	}
}

func TestRunAttributesAlongsideStructuredCause(t *testing.T) {
	start := time.Now()
	backendErr := &time.ParseError{Value: "child input"}
	cause := errs.Wrap(backendErr, "adapter", slog.String("job", "child-job"),
		slog.Time("scheduled", start.Add(-time.Hour)), errs.Key[int]("id").Attr(42))
	child, _ := errs.From(cause)
	var result Event
	s := Scheduler{Observe: func(e Event) { result = e }}
	job := Job{Name: "parent-job", Run: func(context.Context) error { return cause }}
	loop := jobLoop{ctx: t.Context(), job: job, scheduler: &s}
	loop.execute(occurrence{scheduled: start})

	if !errors.Is(result.Err, cause) || !errors.Is(result.Err, backendErr) {
		t.Fatalf("lost original cause: %v", result.Err)
	}
	if original, ok := errors.AsType[*time.ParseError](result.Err); !ok || original != backendErr {
		t.Fatalf("lost original type: %v", result.Err)
	}
	if got, ok := errs.Key[int]("id").From(result.Err); !ok || got != 42 {
		t.Fatalf("lost typed attribute: %v", result.Err)
	}
	detail, ok := errs.From(result.Err)
	if !ok || !reflect.DeepEqual(slices.Collect(detail.Stack()), slices.Collect(child.Stack())) {
		t.Fatal("lost original stack")
	}
	group, ok := errs.Key[[]slog.Attr]("tick").From(result.Err)
	if !ok || !slices.ContainsFunc(group, slog.String("job", "parent-job").Equal) ||
		!slices.ContainsFunc(group, slog.Time("scheduled", start).Equal) {
		t.Errorf("run metadata = %v", group)
	}
	if result.Job != "parent-job" || !result.Scheduled.Equal(start) {
		t.Errorf("occurrence = %+v", result)
	}
	if inner, _ := errs.Key[string]("job").From(result.Err); inner != "child-job" {
		t.Errorf("lost inner job attribute: %q", inner)
	}
}
