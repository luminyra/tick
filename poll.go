package tick

import (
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
	// storeTimeout bounds each Store call of the poll loop, so a stuck
	// database delays polling instead of stopping it.
	storeTimeout = 30 * time.Second
)

// storeCall runs a Store call of the poll loop with storeTimeout.
func storeCall[T any](s *Scheduler, call func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(s.runCtx, storeTimeout)
	defer cancel()
	return call(ctx)
}

// resume catches up a durable job when its loop starts. A job that has
// never fired records the start as its baseline instead, so the
// occurrences it misses before its first run are caught up after a restart
// too.
func (j *jobLoop) resume(start time.Time) {
	store, name := j.scheduler.Store, j.job.Name
	last, err := store.LastFired(j.ctx, name)
	if err != nil {
		j.scheduler.logger().Error("tick: reading the last occurrence failed; missed occurrences are not caught up",
			"job", name, "error", err)
		return
	}
	if last.IsZero() {
		if _, err := store.RecordFired(j.ctx, name, start); err != nil {
			j.scheduler.logger().Error("tick: recording the baseline failed", "job", name, "error", err)
		}
		return
	}
	if first, ok := j.next(last.In(start.Location())).Get(); ok {
		j.dispatchDue(first, start)
	}
}

// dispatchDue handles the occurrences of a durable job from first to now:
// it records the latest of them in the Store and, if this replica records
// it, runs those that the catch-up policy selects. It returns the latest
// due instant, or first if none is due.
func (j *jobLoop) dispatchDue(first, now time.Time) time.Time {
	due := dueInstants(j.next, first, now, j.job.CatchUp.keep())
	if len(due) == 0 {
		return first
	}
	last := due[len(due)-1]
	picks := j.job.CatchUp.pick(due, now)
	won, err := j.scheduler.Store.RecordFired(j.ctx, j.job.Name, last)
	if j.claimed(picks, won, err, "record") {
		occurrences := make([]occurrence, len(picks))
		for i, at := range picks {
			occurrences[i] = occurrence{scheduled: at, claimed: true, exact: true}
		}
		j.fireAll(occurrences)
	}
	return last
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
	interval := s.PollInterval
	if interval == 0 {
		interval = defaultPollInterval
	}
	interval = min(interval, maxWait)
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
	advanced := Mark{LastFired: last.UTC(), NextRun: next(last).OrZero().UTC()}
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
