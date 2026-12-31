package tick

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/fp"
)

var (
	// ErrNotFound reports that a [Store] holds no entry with the given ID.
	ErrNotFound = errs.Sentinel("tick: schedule entry not found", errs.Code.Attr("TICK_NOT_FOUND"))
	// ErrInvalid reports an entry, handler or catch-up policy that cannot be
	// scheduled, such as an unparsable spec, an unknown time zone or a
	// schedule without a future occurrence.
	ErrInvalid = errs.Sentinel("tick: invalid schedule entry", errs.Code.Attr("TICK_INVALID"))
)

// Store persists schedule entries added at run time and the run
// bookkeeping of durable jobs, so that schedules survive a restart and
// missed occurrences can be caught up. Replicas that share a Store fire each
// occurrence once: [Store.Advance] and [Store.RecordFired] are
// compare-and-set operations and only one replica wins each of them.
// Implementations must be safe for concurrent use and keep instants with
// nanosecond precision. [MemoryStore] keeps everything in memory, and
// github.com/luminyra/tick/postgres keeps it in PostgreSQL.
type Store interface {
	// Entry returns the entry with the given ID, or an error matching
	// [ErrNotFound].
	Entry(ctx context.Context, id string) (Entry, error)
	// Entries returns the entries in namespace, ordered by ID.
	Entries(ctx context.Context, namespace string) ([]Entry, error)
	// Save stores e, replacing the entry with the same ID. It is a
	// compare-and-set on the run marks: it stores e and returns true if no
	// entry has e.ID, or if the stored entry's LastFired and NextRun equal
	// prev; otherwise it changes nothing and returns false.
	Save(ctx context.Context, e Entry, prev Mark) (bool, error)
	// Delete removes the entry with the given ID, or returns an error
	// matching [ErrNotFound].
	Delete(ctx context.Context, id string) error
	// Due returns up to limit entries that are not paused, whose Handler is
	// one of handlers, and whose NextRun is not zero and not after until,
	// ordered by NextRun.
	Due(ctx context.Context, until time.Time, handlers []string, limit int) ([]Entry, error)
	// Advance atomically replaces the run marks of the entry with prev.ID
	// with next, and returns true, if that entry exists, is not paused, and
	// its Spec, Location, LastFired and NextRun equal prev's. Otherwise it
	// changes nothing and returns false, so of the replicas racing to handle
	// an occurrence only one records it, and none records one for an entry
	// that was paused, removed or rescheduled since it was read.
	Advance(ctx context.Context, prev Entry, next Mark) (bool, error)
	// LastFired returns the latest occurrence recorded for the durable job,
	// or the zero time if none has been.
	LastFired(ctx context.Context, job string) (time.Time, error)
	// RecordFired atomically records at as the latest occurrence of the
	// durable job, and returns true, if no occurrence has been recorded for
	// it or the recorded one is before at. Otherwise it changes nothing and
	// returns false.
	RecordFired(ctx context.Context, job string, at time.Time) (bool, error)
}

// Mark is the run bookkeeping of a stored [Entry].
type Mark struct {
	LastFired time.Time // Latest occurrence handled, whether it ran or was skipped. Zero if none.
	NextRun   time.Time // Next occurrence due. Zero when the schedule is exhausted.
}

// Entry is a schedule stored in a [Store], such as a reminder or a routine
// that a user created. Create, change, pause and resume entries with
// [Scheduler.Save] and remove them with [Scheduler.Remove]; read them from
// the Store directly. The scheduler that has a [Handler] registered under
// the entry's Handler name runs it.
type Entry struct {
	ID        string // Unique across namespaces.
	Namespace string // Owner or tenant, for listing. Optional.
	Handler   string // Name of the Handler that runs the entry.
	// Spec is the schedule in the format of [ParseSchedule]: a cron
	// expression or preset, "@every 15m", "@once 2026-12-24T09:00:00+08:00",
	// or several of them separated by semicolons.
	Spec     string
	Location string // IANA time zone for calendar specs, such as "Asia/Singapore". Empty means UTC.
	Payload  []byte // Passed to the Handler in each Firing.
	Paused   bool   // A paused entry does not fire. Resuming skips the occurrences missed while paused.
	CatchUp  CatchUp
	// The run marks are maintained by the scheduler. Save ignores the
	// values passed in.
	LastFired time.Time
	NextRun   time.Time
}

func (e Entry) mark() Mark { return Mark{LastFired: e.LastFired, NextRun: e.NextRun} }

// Missed selects what happens to occurrences that a durable job or a stored
// entry missed, because no scheduler was running or because one woke up
// late.
type Missed int

const (
	// SkipMissed drops missed occurrences; the next run is the next
	// occurrence that comes due on time.
	SkipMissed Missed = iota
	// FireOnce runs once for all the missed occurrences, as the latest of
	// them. When an occurrence is also due on time, only that one runs.
	FireOnce
	// FireEach runs each missed occurrence in order, at most CatchUp.Limit
	// of them, keeping the latest.
	FireEach
)

// CatchUp is the policy for missed occurrences. An occurrence counts as
// missed when the scheduler handles it more than a minute after its
// scheduled time. The zero value skips them.
type CatchUp struct {
	Missed Missed
	// Limit caps the occurrences that FireEach replays. Zero means 10; at
	// most 1000.
	Limit int
	// Within ignores missed occurrences scheduled longer than this before
	// the scheduler handles them. Zero replays them however old they are.
	Within time.Duration
}

const (
	missedAfter  = time.Minute // An occurrence handled later than this was missed.
	defaultLimit = 10
	maxLimit     = 1000
)

func (c CatchUp) validate() error {
	switch {
	case c.Missed < SkipMissed || c.Missed > FireEach:
		return errors.New("invalid missed policy")
	case c.Limit < 0 || c.Limit > maxLimit:
		return errors.New("catch-up limit out of range")
	case c.Within < 0:
		return errors.New("negative catch-up window")
	}
	return nil
}

func (c CatchUp) limit() int {
	if c.Limit == 0 {
		return defaultLimit
	}
	return c.Limit
}

// keep is the number of latest due instants that pick needs.
func (c CatchUp) keep() int {
	if c.Missed == FireEach {
		return c.limit() + 1
	}
	return 1
}

// pick selects the occurrences to run from the latest due instants, in
// chronological order, as of now.
func (c CatchUp) pick(due []time.Time, now time.Time) []time.Time {
	if len(due) == 0 {
		return nil
	}
	missed, current := due, []time.Time(nil)
	if latest := due[len(due)-1]; now.Sub(latest) <= missedAfter {
		missed, current = due[:len(due)-1], due[len(due)-1:]
	}
	if c.Within > 0 {
		missed = slices.DeleteFunc(slices.Clone(missed), func(at time.Time) bool { return now.Sub(at) > c.Within })
	}
	switch c.Missed {
	case SkipMissed:
		missed = nil
	case FireOnce:
		if len(current) > 0 {
			missed = nil
		} else if len(missed) > 1 {
			missed = missed[len(missed)-1:]
		}
	case FireEach:
		if n := c.limit(); len(missed) > n {
			missed = missed[len(missed)-n:]
		}
	}
	return append(slices.Clip(missed), current...)
}

type nextFunc func(time.Time) fp.Option[time.Time]

// dueInstants returns up to keep of the latest instants of next in
// [first, now], in order. It widens a window back from now until the window
// holds keep instants or reaches first, so a long outage of a frequent
// schedule does not enumerate every missed instant. A window that holds many
// more, since the schedule runs in bursts, narrows again.
func dueInstants(next nextFunc, first, now time.Time, keep int) []time.Time {
	if first.After(now) {
		return nil
	}
	tail := make([]time.Time, 0, keep)
	add := func(at time.Time) {
		if len(tail) == keep {
			copy(tail, tail[1:])
			tail = tail[:keep-1]
		}
		tail = append(tail, at)
	}
	most := 100 + 8*keep // An even schedule stays below this when the window widens.
	// fill sets tail to the latest instants after cursor, and reports false
	// when there are too many to go through.
	fill := func(cursor time.Time) bool {
		for range most {
			at, ok := next(cursor).Get()
			if !ok || at.After(now) {
				return true
			}
			add(at)
			cursor = at
		}
		return false
	}
	few := now // A window from here holds fewer than keep instants.
	for span := time.Minute; ; span *= 8 {
		tail = tail[:0]
		lo := now.Add(-span)
		whole := span > 100*365*24*time.Hour || !lo.After(first)
		if whole {
			add(first)
			lo = first
		}
		done := fill(lo)
		for !done && few.Sub(lo) > 1 {
			mid := lo.Add(few.Sub(lo) / 2)
			tail = tail[:0]
			switch done = fill(mid); {
			case !done:
				lo = mid
			case len(tail) < keep:
				few, done = mid, false
			}
		}
		if whole || len(tail) == keep {
			return tail
		}
		few = lo
	}
}

// Handler runs the stored entries whose Handler field names it, as a [Job]
// runs a static schedule. Register it with [Scheduler.Handle].
type Handler struct {
	Run     func(context.Context, Firing) error
	Overlap Overlap       // Applies to each entry separately.
	Timeout time.Duration // Zero allows the run to last until completion or shutdown.
}

// Firing is one occurrence of a stored entry, passed to its [Handler].
type Firing struct {
	Entry     Entry     // The entry as stored when the occurrence was claimed.
	Scheduled time.Time // The occurrence's scheduled instant, in the entry's location.
	Missed    bool      // The occurrence is caught up more than a minute after its scheduled time.
}

// Handle registers h for the stored entries whose Handler field is name. It
// panics on an empty name, a nil Run, an invalid Overlap or Timeout, a
// duplicate name, or registration after Start. The scheduler needs a Store
// to run handlers.
func (s *Scheduler) Handle(name string, h Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.stop != nil || s.stopping:
		panic("tick: Handle after start or shutdown")
	case name == "":
		panic("tick: empty handler name")
	case h.Run == nil:
		panic("tick: nil Run for handler " + name)
	case h.Overlap < Skip || h.Overlap > Concurrent:
		panic("tick: invalid overlap policy for handler " + name)
	case h.Timeout < 0:
		panic("tick: negative timeout for handler " + name)
	}
	if _, exists := s.handlers[name]; exists {
		panic("tick: duplicate handler " + name)
	}
	if s.handlers == nil {
		s.handlers = make(map[string]Handler)
	}
	s.handlers[name] = h
}

// entrySchedule parses an entry's spec in its location. The schedule is for
// the caller alone, not for concurrent use.
func entrySchedule(e Entry) (Schedule, error) {
	loc := time.UTC
	if e.Location != "" {
		var err error
		if loc, err = time.LoadLocation(e.Location); err != nil {
			return nil, err
		}
	}
	rule, err := ParseSchedule(e.Spec)
	if err != nil {
		return nil, err
	}
	if u, ok := rule.(union); ok {
		rule = u.cursor()
	}
	return In(loc, rule), nil
}

func invalid(id, reason string, cause error) error {
	if cause != nil {
		return errs.Wrap(errors.Join(ErrInvalid, cause), "tick: entry "+id+": "+reason)
	}
	return errs.Wrap(ErrInvalid, "tick: entry "+id+": "+reason)
}

// Save validates e, computes its next run and stores it in the Store,
// creating the entry or replacing the one with the same ID, and returns the
// stored entry. A new entry first fires at the first occurrence after now,
// not at registration. A change to Spec or Location reschedules the entry
// from now, and so does resuming a paused entry, which skips the
// occurrences missed while it was paused. Other changes, such as a new
// Payload or CatchUp, keep its run marks. Save can be called whether or not
// the scheduler is running; a running scheduler picks the change up at
// once, and other replicas within PollInterval.
//
// Save returns an error matching [ErrInvalid] if e has no ID or Handler, an
// unparsable Spec, an unknown Location, an invalid CatchUp, or, when it
// reschedules, no occurrence after now or none before the year 2262.
func (s *Scheduler) Save(ctx context.Context, e Entry) (Entry, error) {
	if s.Store == nil {
		return Entry{}, errs.New("tick: Save requires a Store")
	}
	switch {
	case e.ID == "":
		return Entry{}, invalid(e.ID, "empty ID", nil)
	case e.Handler == "":
		return Entry{}, invalid(e.ID, "empty handler", nil)
	}
	if err := e.CatchUp.validate(); err != nil {
		return Entry{}, invalid(e.ID, err.Error(), nil)
	}
	rule, err := entrySchedule(e)
	if err != nil {
		return Entry{}, invalid(e.ID, "bad schedule", err)
	}
	e.Payload = slices.Clone(e.Payload)
	for range 8 {
		old, err := s.Store.Entry(ctx, e.ID)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return Entry{}, errs.Wrap(err, "tick: save "+e.ID)
		}
		found := err == nil
		e.LastFired, e.NextRun = old.LastFired, old.NextRun
		if !found || old.Spec != e.Spec || old.Location != e.Location || old.Paused && !e.Paused {
			now := time.Now()
			if e.NextRun = rule.Next(now); e.NextRun.IsZero() {
				return Entry{}, invalid(e.ID, "no occurrence after now", nil)
			}
			if e.NextRun.After(maxInstant) {
				return Entry{}, invalid(e.ID, "no occurrence before the year 2262", nil)
			}
		}
		e.LastFired, e.NextRun = e.LastFired.UTC(), e.NextRun.UTC()
		saved, err := s.Store.Save(ctx, e, old.mark())
		if err != nil {
			return Entry{}, errs.Wrap(err, "tick: save "+e.ID)
		}
		if saved {
			s.wakePoller()
			return e, nil
		}
		// A scheduler advanced the entry between the read and the write.
	}
	return Entry{}, errs.New("tick: save " + e.ID + ": the entry keeps changing")
}

// Pause pauses or resumes the stored entry with the given ID through Save,
// and returns it. Resuming skips the occurrences missed while it was paused.
func (s *Scheduler) Pause(ctx context.Context, id string, paused bool) (Entry, error) {
	if s.Store == nil {
		return Entry{}, errs.New("tick: Pause requires a Store")
	}
	e, err := s.Store.Entry(ctx, id)
	if err != nil {
		return Entry{}, errs.Wrap(err, "tick: pause "+id)
	}
	e.Paused = paused
	return s.Save(ctx, e)
}

// Remove deletes the stored entry with the given ID, or returns an error
// matching [ErrNotFound]. A run that has already started continues.
func (s *Scheduler) Remove(ctx context.Context, id string) error {
	if s.Store == nil {
		return errs.New("tick: Remove requires a Store")
	}
	if err := s.Store.Delete(ctx, id); err != nil {
		return errs.Wrap(err, "tick: remove "+id)
	}
	s.wakePoller()
	return nil
}

func (s *Scheduler) wakePoller() {
	s.mu.Lock()
	wake := s.wake
	s.mu.Unlock()
	if wake != nil {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}
