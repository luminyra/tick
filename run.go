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
				if cause := context.Cause(ctx); cause != nil && errors.Is(err, cause) {
					event.Outcome = Canceled
				}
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

	var err error
	if job.Timeout > 0 {
		var timed context.Context
		err = resil.Timeout(job.Timeout).Do(ctx, func(runCtx context.Context) error {
			timed = runCtx
			return job.Run(runCtx)
		})
		// The timeout can fire between Run returning and Timeout.Do examining
		// its result. Read the child's settled cause after Do returns. Only
		// the job's own deadline sets it to resil.ErrTimeout.
		if context.Cause(timed) == resil.ErrTimeout {
			event.Outcome = TimedOut
			if err == nil {
				err = timed.Err()
			}
			if !errors.Is(err, resil.ErrTimeout) {
				// The parent may have stopped while Run was winding down.
				err = errors.Join(resil.ErrTimeout, err)
			}
			return err
		}
	} else {
		err = job.Run(ctx)
	}
	if ctx.Err() != nil {
		event.Outcome = Canceled
		if err == nil {
			err = ctx.Err()
		}
	}
	return err
}

func (s *Scheduler) observe(event Event) {
	if event.Err != nil {
		job, scheduled := slog.String("job", event.Job), slog.Time("scheduled", event.Scheduled)
		event.Err = errs.Wrap(event.Err, "tick: "+event.Job,
			job, scheduled, slog.GroupAttrs("tick", job, scheduled))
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
