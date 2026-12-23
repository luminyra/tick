package tick

import (
	"context"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/errs"
	"github.com/luminyra/fp"
)

// Job describes a named task. Run should return when its context is canceled.
type Job struct {
	Name     string
	Schedule Schedule
	Run      func(context.Context) error
	Overlap  Overlap
	Timeout  time.Duration // Zero allows the task to run until completion or shutdown.
	// Durable records each occurrence in Scheduler.Store before running
	// it. The Store then arbitrates replicas in place of the Claimer, and a
	// scheduler that starts after a restart, or wakes up late, handles the
	// occurrences it missed according to CatchUp. The schedule must produce
	// the same instants across restarts, as [Every] and the calendar
	// schedules do.
	Durable bool
	CatchUp CatchUp // Policy for missed occurrences of a Durable job.
}

// Overlap controls what happens when a job's previous run is still active.
// Claiming and waiting for a concurrency slot count as part of an active run.
//
// The policy applies within one Scheduler. A [Claimer] arbitrates each
// occurrence, not the job as a whole, so while one replica is still running
// an occurrence, another replica can claim and start the next one. Skip
// extends across replicas when the Claimer also implements [Holder] and the
// job has a Timeout, which bounds the lease it holds while it runs.
type Overlap int

const (
	// Skip reports an Overlapped event for each firing while the job is
	// active in this Scheduler, or, with a [Holder] and a Timeout, on any
	// replica.
	Skip Overlap = iota
	// Queue retains the first pending firing and reports later ones as Overlapped.
	Queue
	// Concurrent allows overlapping runs. Firings missed while waiting for a
	// global concurrency slot coalesce into one run.
	Concurrent
)

// Scheduler runs jobs in process. Its zero value is ready to use. Set its
// configuration and call Add before Start. A Scheduler may be started once
// and must not be copied after its first use.
type Scheduler struct {
	Location      *time.Location // Default time zone for schedules. Nil uses time.Local.
	MaxConcurrent int            // Maximum simultaneous job bodies. Zero is unlimited.
	Claimer       Claimer        // Optional cross-replica claim for each occurrence.
	Observe       func(Event)    // Synchronous callback. Must be fast and concurrency-safe.
	Logger        *slog.Logger   // Logs failures, and panics in Observe or a Schedule. Defaults to slog.Default().
	// ShutdownTimeout bounds the graceful drain that Run performs when its
	// context ends. When it elapses, Run cancels the active runs and returns
	// without waiting for them, as Shutdown does. Zero, or a negative value,
	// waits for every started run.
	ShutdownTimeout time.Duration
	// Store keeps the entries saved at run time and the bookkeeping of
	// Durable jobs. Handlers and Durable jobs require it.
	Store Store
	// PollInterval is how often a scheduler with handlers looks for entries
	// that other replicas saved or that come due, and how soon a Durable job
	// tries a failed Store call again. Zero means 10 seconds, and more than a
	// minute counts as one.
	PollInterval time.Duration

	mu       sync.Mutex
	jobs     map[string]Job
	handlers map[string]Handler
	wake     chan struct{}       // Wakes the poller after a local Save or Remove.
	entries  map[string]*jobLoop // Loops of stored entries with recent runs.
	runCtx   context.Context     // Set by Start for loops created later.
	admit    context.Context
	slots    *conc.Semaphore
	holder   Holder
	stop     chan struct{} // Set on successful Start and closed on the first stop request.
	done     chan struct{} // Closed once stopped and all admitted work has finished.
	cancel   context.CancelFunc
	endAdmit context.CancelFunc // Ends slot waits on the first stop request.
	stopping bool
	work     sync.WaitGroup
}

// Add registers jobs atomically. It panics on invalid jobs, including a zero
// [Spec], duplicate names, or registration after Start or shutdown.
func (s *Scheduler) Add(jobs ...Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop != nil || s.stopping {
		panic("tick: Add after start or shutdown")
	}
	added := make(map[string]Job, len(jobs))
	for _, job := range jobs {
		switch {
		case job.Name == "":
			panic("tick: empty job name")
		case nilSchedule(job.Schedule):
			panic("tick: nil schedule for " + job.Name)
		case uninitializedSpec(job.Schedule):
			panic("tick: uninitialized Spec for " + job.Name)
		case job.Run == nil:
			panic("tick: nil Run for " + job.Name)
		case job.Overlap < Skip || job.Overlap > Concurrent:
			panic("tick: invalid overlap policy for " + job.Name)
		case job.Timeout < 0:
			panic("tick: negative timeout for " + job.Name)
		case job.CatchUp.validate() != nil:
			panic("tick: invalid catch-up policy for " + job.Name)
		}
		if _, exists := added[job.Name]; exists {
			panic("tick: duplicate job " + job.Name)
		}
		if _, exists := s.jobs[job.Name]; exists {
			panic("tick: duplicate job " + job.Name)
		}
		added[job.Name] = job
	}
	if s.jobs == nil {
		s.jobs = added
	} else {
		maps.Copy(s.jobs, added)
	}
}

// Start starts a timer loop for each job. The startup context supplies values
// to runs. Its cancellation after Start has returned does not stop them.
// Start returns an error for a negative MaxConcurrent or PollInterval, and
// for handlers or Durable jobs without a Store. When the Claimer
// implements [Holder], it logs a warning for each Skip job without a
// Timeout, as such a job can overlap across replicas.
func (s *Scheduler) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop != nil || s.stopping {
		return errs.New("tick: scheduler already started or stopped")
	}
	if err := context.Cause(ctx); err != nil {
		return errs.Wrap(err, "tick: start")
	}
	if s.MaxConcurrent < 0 {
		return errs.New("tick: negative MaxConcurrent")
	}
	if s.PollInterval < 0 {
		return errs.New("tick: negative PollInterval")
	}
	if s.Store == nil {
		if len(s.handlers) > 0 {
			return errs.New("tick: handlers require a Store")
		}
		for _, job := range s.jobs {
			if job.Durable {
				return errs.New("tick: durable job " + job.Name + " requires a Store")
			}
		}
	}
	var slots *conc.Semaphore
	if s.MaxConcurrent > 0 {
		slots = conc.NewSemaphore(int64(s.MaxConcurrent))
	}
	loc := s.Location
	if loc == nil {
		loc = time.Local
	}
	ctx, s.cancel = context.WithCancel(context.WithoutCancel(ctx))
	admit, endAdmit := context.WithCancel(ctx)
	s.endAdmit = endAdmit
	s.stop = make(chan struct{})
	start := time.Now().In(loc)
	s.runCtx, s.admit, s.slots = ctx, admit, slots
	s.holder, _ = s.Claimer.(Holder)
	for _, job := range s.jobs {
		loop := s.newLoop(job, "")
		loop.durable = job.Durable
		if loop.holder == nil && s.holder != nil && job.Overlap == Skip {
			s.logger().Warn("tick: Skip without Timeout applies only within this replica; set Job.Timeout to hold a lease across replicas",
				"job", job.Name)
		}
		s.work.Go(func() { loop.run(start) })
	}
	if len(s.handlers) > 0 {
		s.wake = make(chan struct{}, 1)
		s.entries = make(map[string]*jobLoop)
		s.work.Go(s.poll)
	}
	return nil
}

// newLoop creates the loop of a static job, or of a stored entry when entry
// is its ID. Call it with the lock held after Start.
func (s *Scheduler) newLoop(job Job, entry string) *jobLoop {
	loop := &jobLoop{scheduler: s, job: job, entry: entry, ctx: s.runCtx, admit: s.admit, slots: s.slots}
	if s.holder != nil && job.Overlap == Skip && job.Timeout > 0 {
		loop.holder = s.holder
	}
	return loop
}

// Wait blocks until Shutdown or Close has stopped the scheduler and all work
// has returned, even if every schedule has already returned a zero time.
func (s *Scheduler) Wait() error {
	s.mu.Lock()
	done := s.doneLocked()
	s.mu.Unlock()
	<-done
	return nil
}

// Shutdown stops new firings and drains runs that have started. Queued
// overlap firings and runs still waiting for a concurrency slot are
// discarded. If ctx expires, Shutdown cancels the active runs and returns
// the context's cause. Use Wait or Close to join jobs still winding down.
func (s *Scheduler) Shutdown(ctx context.Context) error {
	done := s.requestStop(false)
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.requestStop(true)
		return errs.Wrap(context.Cause(ctx), "tick: shutdown")
	}
}

// Close immediately cancels all active runs and waits for them to return.
func (s *Scheduler) Close() error {
	<-s.requestStop(true)
	return nil
}

// Run starts the scheduler and gracefully drains it when ctx ends, for at
// most ShutdownTimeout if it is set. Calling Shutdown or Close from another
// goroutine also unblocks Run.
func (s *Scheduler) Run(ctx context.Context) error {
	if err := s.Start(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	done := s.doneLocked()
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		drain := context.WithoutCancel(ctx)
		if s.ShutdownTimeout > 0 {
			var cancel context.CancelFunc
			drain, cancel = context.WithTimeout(drain, s.ShutdownTimeout)
			defer cancel()
		}
		return s.Shutdown(drain)
	case <-done:
		return nil
	}
}

func (s *Scheduler) doneLocked() chan struct{} {
	if s.done == nil {
		s.done = make(chan struct{})
	}
	return s.done
}

func (s *Scheduler) requestStop(force bool) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	done := s.doneLocked()
	if force && s.cancel != nil {
		s.cancel()
	}
	if !s.stopping {
		s.stopping = true
		if s.stop == nil {
			close(done)
		} else {
			close(s.stop)
			s.endAdmit()
			go func() {
				s.work.Wait()
				s.cancel()
				close(done)
			}()
		}
	}
	return done
}

type occurrence struct {
	scheduled time.Time
	next      time.Time // Next planned firing, used for claim expiry.
	claimed   bool      // A queued occurrence claims when it fires. A durable one is claimed in the Store.
	// exact marks an occurrence claimed in the Store and dispatched
	// explicitly. It is not merged with a wait for a concurrency slot that
	// ended after its scheduled time, and never blocks its dispatcher.
	exact bool
	run   func(context.Context) error // Replaces Job.Run, for a stored entry.
}

// One timer loop owns each schedule. Admission and the single queue slot
// share the scheduler's mutex with shutdown, so it cannot miss a new worker.
type jobLoop struct {
	scheduler *Scheduler
	job       Job
	entry     string // ID of a stored entry; empty for a static job.
	durable   bool   // A static job whose occurrences are recorded in the Store.
	ctx       context.Context
	admit     context.Context // Like ctx, but also ends when shutdown begins.
	slots     *conc.Semaphore
	holder    Holder // Set for a Skip job with a Timeout when the Claimer can hold leases.
	active    int    // Runs started and not yet finished; several under Concurrent.
	// waiting is non-nil only while a worker is blocked on the global
	// semaphore. resumed marks the end of that wait for a late timer or claim.
	waiting chan struct{}
	resumed time.Time
	queued  fp.Option[occurrence]

	// These belong to the loop of a durable job: whether its last Store call
	// failed, and the latest occurrence reported as failed for that.
	failing  bool
	reported time.Time
}

func (j *jobLoop) run(start time.Time) {
	if j.durable {
		j.runDurable(start)
		return
	}
	loc := start.Location()
	at, ok := j.next(start).Get()
	if !ok {
		return
	}
	timer := time.NewTimer(untilWithin(at))
	defer timer.Stop()
	for {
		select {
		case <-j.scheduler.stop:
			return
		case <-timer.C:
			if d := time.Until(at); d > 0 {
				// The wait was capped, or the wall clock was set back.
				timer.Reset(min(d, maxWait))
				continue
			}
			// Every replica must use the same claim expiry for this
			// occurrence, even when it coalesces later missed firings.
			next := j.next(at.In(loc))
			coalesced := j.fire(occurrence{scheduled: at, next: next.OrZero()})
			now := time.Now().In(loc)
			if candidate, exists := next.Get(); exists && (coalesced || !candidate.After(now)) {
				// A late wake or a wait for capacity can span several firings.
				// Resume from now after dispatching only the waiting run.
				next = j.next(now)
			}
			at, ok = next.Get()
			if !ok {
				return
			}
			timer.Reset(untilWithin(at))
		}
	}
}

// maxWait caps a single timer wait. Schedules are in wall-clock time, but a
// timer measures elapsed time, which stops while the machine sleeps and does
// not follow a change of the wall clock. Waking up at least this often and
// checking the wall clock again bounds how late such a change can make a
// firing.
const maxWait = time.Minute

// untilWithin returns how long to wait for at, capped at maxWait.
func untilWithin(at time.Time) time.Duration {
	return min(time.Until(at), maxWait)
}

// fire reports whether this tick was merged with a worker waiting for a slot.
func (j *jobLoop) fire(o occurrence) bool {
	s := j.scheduler
	s.mu.Lock()
	switch {
	case s.stopping:
		s.mu.Unlock()
	case j.waiting != nil:
		ready := j.waiting
		s.mu.Unlock()
		s.observe(j.event(o.scheduled, Overlapped, nil))
		if o.exact {
			return true
		}
		select {
		case <-ready:
		case <-s.stop:
		}
		return true
	case !o.exact && !o.scheduled.After(j.resumed):
		// The waiter got its slot before the timer loop was scheduled.
		s.mu.Unlock()
		s.observe(j.event(o.scheduled, Overlapped, nil))
		return true
	case j.active == 0 || j.job.Overlap == Concurrent:
		j.launch(o)
		s.mu.Unlock()
	case j.job.Overlap == Queue && j.queued.IsNone():
		if s.Claimer == nil || o.claimed {
			j.queued = fp.Some(o)
			s.mu.Unlock()
			break
		}
		s.mu.Unlock()
		j.claimQueued(o)
	default:
		s.mu.Unlock()
		s.observe(j.event(o.scheduled, Overlapped, nil))
	}
	return false
}

// fireAll dispatches occurrences claimed in the Store. Several caught-up
// occurrences run one after another in a single worker, which counts as
// one active run for the overlap policy.
func (j *jobLoop) fireAll(occurrences []occurrence) {
	if len(occurrences) == 1 {
		j.fire(occurrences[0])
		return
	}
	s := j.scheduler
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return
	}
	if j.active > 0 && j.job.Overlap != Concurrent {
		s.mu.Unlock()
		for _, o := range occurrences {
			s.observe(j.event(o.scheduled, Overlapped, nil))
		}
		return
	}
	j.active++
	s.work.Go(func() {
		defer j.finish()
		for _, o := range occurrences {
			s.mu.Lock()
			stopping := s.stopping
			s.mu.Unlock()
			if stopping {
				s.observe(j.event(o.scheduled, Canceled, context.Canceled))
				continue
			}
			j.execute(o)
		}
	})
	s.mu.Unlock()
}

func (j *jobLoop) event(scheduled time.Time, outcome Outcome, err error) Event {
	return Event{Job: j.job.Name, Entry: j.entry, Scheduled: scheduled, Outcome: outcome, Err: err}
}

// next calls the job's schedule. A panic, or an instant that is not strictly
// after its argument, is logged and ends the schedule, so a faulty Schedule
// stops its own job instead of the process, and cannot make it fire in a
// busy loop.
func (j *jobLoop) next(after time.Time) fp.Option[time.Time] {
	return j.nextOf(j.job.Schedule, after)
}

func (j *jobLoop) nextOf(rule Schedule, after time.Time) fp.Option[time.Time] {
	var at time.Time
	if err := errs.Recover(func() { at = rule.Next(after) }); err != nil {
		j.scheduler.logger().Error("tick: schedule panicked, job stopped", "job", j.job.Name, "error", err)
		return fp.None[time.Time]()
	}
	if !at.IsZero() && !at.After(after) {
		j.scheduler.logger().Error("tick: schedule did not advance, job stopped", "job", j.job.Name,
			"after", after, "next", at)
		return fp.None[time.Time]()
	}
	return fp.OptionOf(at, !at.IsZero())
}

// queue is called with the scheduler lock held, after a claim for o. The
// active run may have finished while the claim was in flight; start o then.
func (j *jobLoop) queue(o occurrence) {
	if j.active > 0 {
		j.queued = fp.Some(o)
	} else {
		j.launch(o)
	}
}

// claimQueued claims a queued occurrence on the timer goroutine when it
// fires. Its claim window ends at the next firing, so claiming when the
// active run finishes could be too late however long that run takes.
func (j *jobLoop) claimQueued(o occurrence) {
	s := j.scheduler
	outcome := Failed
	conc.Run(func() (err error) {
		outcome, err = s.claim(j.ctx, j.info(o), o.next)
		return err
	}, func(err error, p *conc.Panic) {
		if p != nil {
			err = panicError{*p}
		}
		if outcome == Succeeded && err == nil {
			o.claimed = true
			s.mu.Lock()
			stopping := s.stopping
			if !stopping {
				j.queue(o)
			}
			s.mu.Unlock()
			if !stopping {
				return
			}
			outcome, err = Canceled, context.Canceled
		}
		s.observe(j.event(o.scheduled, outcome, err))
	})
}

// launch is called with the scheduler lock held. Deferred completion also
// hands off queued work when a job exits its worker with runtime.Goexit.
func (j *jobLoop) launch(o occurrence) {
	j.active++
	j.scheduler.work.Go(func() {
		defer j.finish()
		j.execute(o)
	})
}

// acquireSlot reserves capacity after a successful claim. Several claims can
// be in flight when the pool fills. Keep one waiter per job and merge any
// already admitted occurrences that would replay work from the same wait.
func (j *jobLoop) acquireSlot(o occurrence) (Outcome, error) {
	s := j.scheduler
	s.mu.Lock()
	if j.waiting != nil || !o.exact && !o.scheduled.After(j.resumed) {
		s.mu.Unlock()
		return Overlapped, nil
	}
	if j.slots.TryAcquire(1) {
		s.mu.Unlock()
		return Succeeded, nil
	}
	ready := make(chan struct{})
	j.waiting = ready
	s.mu.Unlock()

	err := j.slots.Acquire(j.admit, 1)
	s.mu.Lock()
	j.resumed = time.Now()
	j.waiting = nil
	close(ready)
	s.mu.Unlock()
	if err != nil {
		return Canceled, err
	}
	return Succeeded, nil
}

func (j *jobLoop) finish() {
	s := j.scheduler
	s.mu.Lock()
	j.active--
	queued, ok := j.queued.Get()
	j.queued = fp.None[occurrence]()
	if !ok {
		s.mu.Unlock()
		return
	}
	if !s.stopping {
		j.launch(queued)
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	s.observe(j.event(queued.scheduled, Canceled, context.Canceled))
}
