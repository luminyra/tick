package tick

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/luminyra/fp"
)

const (
	defaultPollInterval = 10 * time.Second
	pollBatch           = 100 // Due entries read per query.
	// storeTimeout bounds each Store call of the poll loop and of durable
	// jobs, so a stuck database delays them instead of stopping them.
	storeTimeout = 30 * time.Second
)

// storeCall runs a Store call of a loop with storeTimeout.
func storeCall[T any](s *Scheduler, call func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(s.runCtx, storeTimeout)
	defer cancel()
	return call(ctx)
}

// pollInterval returns the time between polls, and between tries of a durable
// job's failed Store call.
func (s *Scheduler) pollInterval() time.Duration {
	return min(cmp.Or(s.PollInterval, defaultPollInterval), maxWait)
}

// runDurable is the timer loop of a durable job. An occurrence stays due
// until the Store has recorded it, by this replica or another: while the
// Store fails, the loop tries again every PollInterval and at the next
// occurrence, and the catch-up policy then selects what runs late.
func (j *jobLoop) runDurable(start time.Time) {
	loc := start.Location()
	var first time.Time // The earliest unrecorded occurrence, once the Store told the last recorded one.
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-j.scheduler.stop:
			return
		case <-timer.C:
		}
		if first.IsZero() {
			at, op, err := j.resume(start)
			if err != nil {
				timer.Reset(j.storeFailed(j.next(start).OrZero(), time.Now().In(loc), op, err))
				continue
			}
			if first = at; first.IsZero() {
				return // The schedule has ended.
			}
		}
		now := time.Now().In(loc)
		if !first.After(now) {
			last, err := j.dispatchDue(first, now)
			if err != nil {
				timer.Reset(j.storeFailed(first, now, "record", err))
				continue
			}
			if first = j.next(last).OrZero(); first.IsZero() {
				return
			}
		}
		j.failing = false
		// A capped wait, or one during which the clock was set back, ends
		// before first is due and starts again.
		timer.Reset(untilWithin(first))
	}
}

// resume returns the first occurrence of a durable job that the Store has
// not recorded, or the zero time if there is none. A job that has never
// fired records the start as its baseline, so the occurrences it misses
// before its first run are caught up after a restart too. With an error, it
// returns the operation that failed.
func (j *jobLoop) resume(start time.Time) (time.Time, string, error) {
	store, name := j.scheduler.Store, j.job.Name
	last, err := storeCall(j.scheduler, func(ctx context.Context) (time.Time, error) { return store.LastFired(ctx, name) })
	if err != nil {
		return time.Time{}, "read the last occurrence", err
	}
	if last.IsZero() {
		if _, err := storeCall(j.scheduler, func(ctx context.Context) (bool, error) { return store.RecordFired(ctx, name, start) }); err != nil {
			return time.Time{}, "record the baseline", err
		}
		return j.next(start).OrZero(), "", nil
	}
	first := j.next(last.In(start.Location())).OrZero()
	// A replica whose clock is ahead may have recorded one that is still to
	// come here.
	if at, ok := j.next(start).Get(); ok && (first.IsZero() || at.Before(first)) {
		first = at
	}
	return first, "", nil
}

// dispatchDue handles the occurrences of a durable job from first, which is
// due, to now: it records the latest of them in the Store and, if this
// replica records it, runs those that the catch-up policy selects. It
// returns the latest due instant. With an error nothing ran, unless the
// Store recorded the instant all the same: then the next try finds it taken,
// and the occurrence is lost rather than run twice.
func (j *jobLoop) dispatchDue(first, now time.Time) (time.Time, error) {
	due := dueInstants(j.next, first, now, j.job.CatchUp.keep())
	last := due[len(due)-1]
	picks := j.job.CatchUp.pick(due, now)
	won, err := storeCall(j.scheduler, func(ctx context.Context) (bool, error) {
		return j.scheduler.Store.RecordFired(ctx, j.job.Name, last)
	})
	if err != nil {
		return time.Time{}, err
	}
	if j.claimed(picks, won, nil, "record") {
		occurrences := make([]occurrence, len(picks))
		for i, at := range picks {
			occurrences[i] = occurrence{scheduled: at, claimed: true, exact: true}
		}
		j.fireAll(occurrences)
	}
	return last, nil
}

// storeFailed reports a failed Store call of a durable job and returns how
// long to wait before the next try. Of the occurrences due from first, it
// reports each that would have run as failed, once however long the Store
// fails, and logs the first failure when there is none.
func (j *jobLoop) storeFailed(first, now time.Time, op string, err error) time.Duration {
	wait := j.scheduler.pollInterval()
	upcoming := first
	var picks []time.Time
	if !first.IsZero() && !first.After(now) {
		due := dueInstants(j.next, first, now, j.job.CatchUp.keep())
		last := due[len(due)-1]
		picks = slices.DeleteFunc(j.job.CatchUp.pick(due, now), func(at time.Time) bool { return !at.After(j.reported) })
		j.reported = last
		upcoming = j.next(last).OrZero()
	}
	if len(picks) > 0 || !j.failing {
		j.claimed(picks, false, err, op)
	}
	j.failing = true
	if !upcoming.IsZero() {
		wait = min(wait, untilWithin(upcoming))
	}
	return wait
}

// claimed reports whether a Store write claimed the picked occurrences.
// Otherwise it reports each of them as failed, canceled or claimed by
// another replica.
func (j *jobLoop) claimed(picks []time.Time, won bool, err error, op string) bool {
	if err == nil && won {
		return true
	}
	outcome := ClaimedElsewhere
	if err != nil {
		outcome = Failed
		if cause := context.Cause(j.ctx); cause != nil && errors.Is(err, cause) {
			outcome = Canceled
		}
		err = fmt.Errorf("%s: %w", op, err)
		if len(picks) == 0 {
			j.scheduler.logger().Error("tick: "+op+" failed", "job", j.job.Name, "entry", j.entry, "error", err)
		}
	}
	for _, at := range picks {
		j.scheduler.observe(j.event(at, outcome, err))
	}
	return false
}

// poll dispatches stored entries as they come due. Each round reads the
// entries due before the next round, then sleeps until the earliest of
// them, PollInterval, or a local change.
func (s *Scheduler) poll() {
	s.mu.Lock()
	handlers := slices.Sorted(maps.Keys(s.handlers))
	wake := s.wake
	s.mu.Unlock()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-timer.C:
		case <-wake:
		}
		timer.Reset(s.pollOnce(handlers))
	}
}

// pollOnce runs one round and returns how long to sleep.
func (s *Scheduler) pollOnce(handlers []string) time.Duration {
	interval := s.pollInterval()
	now := time.Now()
	entries, err := storeCall(s, func(ctx context.Context) ([]Entry, error) {
		return s.Store.Due(ctx, now.Add(interval), handlers, pollBatch)
	})
	if err != nil {
		if context.Cause(s.runCtx) == nil { // Not a forced shutdown.
			s.logger().Error("tick: reading due entries failed", "error", err)
		}
		return interval
	}
	s.pruneLoops()
	wait, progressed := interval, false
	for _, e := range entries {
		if e.NextRun.After(now) {
			return min(wait, time.Until(e.NextRun))
		}
		select {
		case <-s.stop:
			return 0
		default:
		}
		progressed = s.process(e, now) || progressed
	}
	if len(entries) == pollBatch && progressed {
		return 0 // More entries may be due.
	}
	return wait
}

// process handles the due occurrences of a stored entry and reports whether
// it advanced the entry.
func (s *Scheduler) process(e Entry, now time.Time) bool {
	s.mu.Lock()
	handler := s.handlers[e.Handler]
	id := e.Handler + "/" + e.ID
	loop := s.entries[id]
	if loop == nil {
		loop = s.newLoop(Job{Name: e.Handler, Overlap: handler.Overlap, Timeout: handler.Timeout}, e.ID)
		s.entries[id] = loop
	}
	s.mu.Unlock()

	rule, err := entrySchedule(e)
	if err == nil {
		// The catch-up policy sizes the slices below; a bad one would panic.
		err = e.CatchUp.validate()
	}
	if err == nil && e.NextRun.Before(time.Unix(0, 0)) {
		// The store wrapped an instant that was too late for it.
		err = errors.New("next run out of range")
	}
	if err != nil {
		// Save validates entries, so another writer stored this one. Stop
		// it rather than read it again in every round.
		s.logger().Error("tick: stored entry is invalid and is stopped", "job", e.Handler, "entry", e.ID, "error", err)
		won, _ := storeCall(s, func(ctx context.Context) (bool, error) {
			return s.Store.Advance(ctx, e, Mark{LastFired: e.LastFired})
		})
		return won
	}
	next := func(after time.Time) fp.Option[time.Time] { return loop.nextOf(rule, after) }
	loc, _ := time.LoadLocation(e.Location) // Validated by entrySchedule.
	due := dueInstants(next, e.NextRun.In(loc), now.In(loc), e.CatchUp.keep())
	last := due[len(due)-1]
	advanced := Mark{LastFired: last.UTC()}
	if at, ok := next(last).Get(); ok && !at.After(maxInstant) {
		advanced.NextRun = at.UTC()
	}
	picks := e.CatchUp.pick(due, now)
	won, err := storeCall(s, func(ctx context.Context) (bool, error) {
		return s.Store.Advance(ctx, e, advanced)
	})
	if !loop.claimed(picks, won, err, "advance") {
		return false
	}
	e.LastFired, e.NextRun = advanced.LastFired, advanced.NextRun
	occurrences := make([]occurrence, len(picks))
	for i, at := range picks {
		firing := Firing{Entry: e, Scheduled: at, Missed: now.Sub(at) > missedAfter}
		occurrences[i] = occurrence{scheduled: at, claimed: true, exact: true, run: func(ctx context.Context) error {
			return handler.Run(ctx, firing)
		}}
	}
	loop.fireAll(occurrences)
	return true
}

// pruneLoops forgets entry loops that have nothing running or waiting, so
// the map holds only entries with recent activity.
func (s *Scheduler) pruneLoops() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, loop := range s.entries {
		if loop.active == 0 && loop.waiting == nil && loop.queued.IsNone() {
			delete(s.entries, id)
		}
	}
}
