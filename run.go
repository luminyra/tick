package tick

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
)

func (s *Scheduler) execute(ctx context.Context, job Job, scheduled, next time.Time, slots *conc.Semaphore) {
	event := Event{Job: job.Name, Scheduled: scheduled}
	info := runInfo{
		job:       job.Name,
		scheduled: scheduled,
		key:       job.Name + "@" + scheduled.UTC().Format(time.RFC3339Nano),
	}
	// Publish from finish itself: runtime.Goexit unwinds the worker after the
	// callback and never returns to the statement following conc.Run.
	conc.Run(func() error {
		if cause := context.Cause(ctx); cause != nil {
			event.Outcome = Canceled
			return cause
		}
		if s.Claimer != nil {
			if next.IsZero() {
				next = scheduled.Add(24 * time.Hour)
			}
			if !time.Now().Before(next) {
				return fmt.Errorf("claim window expired at %s", next.UTC().Format(time.RFC3339Nano))
			}
			won, err := s.Claimer.Claim(ctx, info.key, next)
			if err != nil {
				return fmt.Errorf("claim: %w", err)
			}
			if !won {
				event.Outcome = ClaimedElsewhere
				return nil
			}
		}
		if slots != nil {
			if err := slots.Acquire(ctx, 1); err != nil {
				event.Outcome = Canceled
				return err
			}
			defer slots.Release(1)
		}
		// Claim or semaphore admission may have raced with shutdown.
		if cause := context.Cause(ctx); cause != nil {
			event.Outcome = Canceled
			return cause
		}
		return invoke(context.WithValue(ctx, runContextKey{}, info), job, &event)
	}, func(err error, p *conc.Panic) {
		if p != nil {
			err = *p
		}
		if err != nil && event.Outcome == Succeeded {
			event.Outcome = Failed
		}
		event.Err = err
		s.observe(event)
	})
}

func invoke(ctx context.Context, job Job, event *Event) error {
	event.Started = time.Now()
	defer func() { event.Duration = time.Since(event.Started) }()

	run := func(runCtx context.Context) error {
		err := job.Run(runCtx)
		if runCtx.Err() == nil {
			return err
		}
		if context.Cause(runCtx) == resil.ErrTimeout {
			event.Outcome = TimedOut
		} else {
			event.Outcome = Canceled
		}
		if err == nil {
			return runCtx.Err()
		}
		return err
	}
	if job.Timeout > 0 {
		err := resil.Timeout(job.Timeout).Do(ctx, run)
		// If shutdown arrived while the job was cleaning up after its own
		// timeout, resil sees a canceled parent. Preserve the first cause.
		if event.Outcome == TimedOut && !errors.Is(err, resil.ErrTimeout) {
			return errors.Join(resil.ErrTimeout, err)
		}
		return err
	}
	return run(ctx)
}

func (s *Scheduler) observe(event Event) {
	if event.Err != nil {
		event.Err = errs.Wrap(event.Err, "tick: "+event.Job,
			slog.String("job", event.Job), slog.Time("scheduled", event.Scheduled))
	}
	if s.Observe != nil {
		s.Observe(event)
		return
	}
	if event.Outcome == Failed || event.Outcome == TimedOut {
		logger := s.Logger
		if logger == nil {
			logger = slog.Default()
		}
		logger.Error("scheduled job failed", "job", event.Job, "scheduled", event.Scheduled, "error", event.Err)
	}
}
