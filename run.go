package tick

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/errs"
	"github.com/luminyra/fp"
	"github.com/luminyra/resil"
)

func (j *jobLoop) execute(o occurrence) {
	ctx, job, s := j.ctx, j.job, j.scheduler
	event := j.event(o.scheduled, Succeeded, nil)
	info := j.info(o)
	// Publish from finish itself: runtime.Goexit unwinds the worker after the
	// callback and never returns to the statement following conc.Run.
	conc.Run(func() error {
		var err error
		if cause := context.Cause(ctx); cause != nil {
			event.Outcome = Canceled
			return cause
		}
		if s.Claimer != nil && !o.claimed {
			event.Outcome, err = s.claim(ctx, info, o.next)
			if event.Outcome != Succeeded {
				return err
			}
		}
		if j.slots != nil {
			event.Outcome, err = j.acquireSlot(o)
			if event.Outcome != Succeeded {
				return err
			}
			defer j.slots.Release(1)
		}
		// Claim or semaphore admission may have raced with shutdown.
		if cause := context.Cause(ctx); cause != nil {
			event.Outcome = Canceled
			return cause
		}
		if j.holder != nil {
			var release func(context.Context) error
			expires := time.Now().Add(job.Timeout)
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadlineCause(ctx, expires, resil.ErrTimeout)
			defer cancel()
			event.Outcome, release, err = j.hold(ctx, expires)
			if event.Outcome == Succeeded {
				defer j.release(release)
			}
			if context.Cause(ctx) == resil.ErrTimeout || !time.Now().Before(expires) {
				event.Outcome = TimedOut
				return errors.Join(resil.ErrTimeout, context.DeadlineExceeded, err)
			}
			if event.Outcome != Succeeded {
				return err
			}
			if cause := context.Cause(ctx); cause != nil {
				event.Outcome = Canceled
				return cause
			}
		}
		run := job.Run
		if o.run != nil {
			run = o.run
		}
		return invoke(context.WithValue(ctx, runContextKey{}, info), run, job.Timeout, &event)
	}, func(err error, p *conc.Panic) {
		if p != nil {
			err = panicError{*p}
		}
		if err != nil && event.Outcome == Succeeded {
			event.Outcome = Failed
		}
		event.Err = err
		s.observe(event)
	})
}

func (j *jobLoop) info(o occurrence) runInfo {
	return runInfo{
		job:       j.job.Name,
		entry:     j.entry,
		scheduled: o.scheduled,
		key:       j.key() + "@" + o.scheduled.UTC().Format(time.RFC3339Nano),
	}
}

// key names the job in claims and leases: the job name, or for a stored
// entry its handler name, a slash and its ID.
func (j *jobLoop) key() string {
	if j.entry == "" {
		return j.job.Name
	}
	return j.job.Name + "/" + j.entry
}

func (s *Scheduler) claim(ctx context.Context, info runInfo, next time.Time) (Outcome, error) {
	expires := fp.OptionOf(next, !next.IsZero()).OrFunc(func() time.Time {
		return info.scheduled.Add(24 * time.Hour)
	})
	if !time.Now().Before(expires) {
		return Failed, fmt.Errorf("claim window expired at %s", expires.UTC().Format(time.RFC3339Nano))
	}
	won, err := s.Claimer.Claim(ctx, info.key, expires)
	if err != nil {
		outcome := Failed
		if cause := context.Cause(ctx); cause != nil && errors.Is(err, cause) {
			outcome = Canceled
		}
		return outcome, fmt.Errorf("claim: %w", err)
	}
	if !won {
		return ClaimedElsewhere, nil
	}
	return Succeeded, nil
}

// hold takes the job's cross-replica lease for one run, which cannot outlast
// the job's Timeout. Another replica's lease in force makes the occurrence
// Overlapped.
func (j *jobLoop) hold(ctx context.Context, expires time.Time) (Outcome, func(context.Context) error, error) {
	release, ok, err := j.holder.Hold(ctx, j.key(), expires)
	switch {
	case err != nil:
		outcome := Failed
		if cause := context.Cause(ctx); cause != nil && errors.Is(err, cause) {
			outcome = Canceled
		}
		return outcome, nil, fmt.Errorf("hold: %w", err)
	case !ok:
		return Overlapped, nil, nil
	}
	return Succeeded, release, nil
}

// release gives up the lease after the run, however it ended. A failure is
// only logged: the lease lapses at its expiry anyway, so release gets at
// most the job's Timeout, even during a forced shutdown.
func (j *jobLoop) release(release func(context.Context) error) {
	if release == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(j.ctx), j.job.Timeout)
	defer cancel()
	var err error
	if p := errs.Recover(func() { err = release(ctx) }); p != nil {
		err = p
	}
	if err != nil {
		j.scheduler.logger().Error("tick: releasing the job lease failed", "job", j.job.Name, "error", err)
	}
}

func invoke(ctx context.Context, run func(context.Context) error, timeout time.Duration, event *Event) error {
	event.Started = time.Now()
	defer func() { event.Duration = time.Since(event.Started) }()

	var err error
	if timeout > 0 {
		var timed context.Context
		err = resil.Timeout(timeout).Do(ctx, func(runCtx context.Context) error {
			timed = runCtx
			return run(runCtx)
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
		err = run(ctx)
	}
	if ctx.Err() != nil {
		event.Outcome = Canceled
		if err == nil {
			err = ctx.Err()
		}
	}
	return err
}

// panicError reports a panic in a job or a Claimer. Its message is a single
// line, as the stack of a conc.Panic would otherwise fill the message of
// every log record; observe adds the stack as an attribute instead. The
// conc.Panic stays in the chain for errors.As.
type panicError struct{ p conc.Panic }

func (e panicError) Error() string { return fmt.Sprintf("panic: %v", e.p.Value) }

func (e panicError) Unwrap() error { return e.p }

func (s *Scheduler) observe(event Event) {
	if event.Err != nil {
		job, scheduled := slog.String("job", event.Job), slog.Time("scheduled", event.Scheduled)
		identity := []slog.Attr{job, scheduled}
		if event.Entry != "" {
			identity = append(identity, slog.String("entry", event.Entry))
		}
		attrs := append(slices.Clone(identity), slog.GroupAttrs("tick", identity...))
		if pe, ok := event.Err.(panicError); ok {
			// The stack of the goroutine that panicked; the error's own
			// stacktrace only shows where tick recorded it.
			attrs = append(attrs, slog.String("stack", pe.p.Stack))
		}
		event.Err = errs.Wrap(event.Err, "tick: "+event.Job, attrs...)
	}
	if s.Observe != nil {
		// A panicking observer must not take down the process. Job panics
		// are already isolated by conc.Run.
		if err := errs.Recover(func() { s.Observe(event) }); err != nil {
			s.logger().Error("tick: Observe panicked", "job", event.Job, "scheduled", event.Scheduled, "error", err)
		}
		return
	}
	if event.Outcome == Failed || event.Outcome == TimedOut {
		s.logger().Error("scheduled job failed", "job", event.Job, "scheduled", event.Scheduled, "error", event.Err)
	}
}

func (s *Scheduler) logger() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}
