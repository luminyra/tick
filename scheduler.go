package tick

import (
	"context"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/errs"
)

// Job describes a named task. Run should return when its context is canceled.
type Job struct {
	Name     string
	Schedule Schedule
	Run      func(context.Context) error
	Overlap  Overlap
	Timeout  time.Duration // Zero allows the task to run until completion or shutdown.
}

// Overlap controls what happens when a job's previous run is still active.
// Claiming and waiting for a concurrency slot count as part of an active run.
type Overlap int

const (
	// Skip reports an Overlapped event for each firing while the job is active.
	Skip Overlap = iota
	// Queue retains the first pending firing and reports later ones as Overlapped.
	Queue
	// Concurrent starts every firing, subject to the scheduler's concurrency limit.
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
	Logger        *slog.Logger   // Logs failures when Observe is nil. Defaults to slog.Default().

	mu       sync.Mutex
	jobs     map[string]Job
	stop     chan struct{} // Set on successful Start and closed on the first stop request.
	done     chan struct{} // Closed once stopped and all admitted work has finished.
	cancel   context.CancelFunc
	stopping bool
	work     sync.WaitGroup
}

// Add registers jobs atomically. It panics on invalid jobs, duplicate names,
// or registration after Start or shutdown.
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
		case job.Run == nil:
			panic("tick: nil Run for " + job.Name)
		case job.Overlap < Skip || job.Overlap > Concurrent:
			panic("tick: invalid overlap policy for " + job.Name)
		case job.Timeout < 0:
			panic("tick: negative timeout for " + job.Name)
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
		panic("tick: negative MaxConcurrent")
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
	s.stop = make(chan struct{})
	start := time.Now().In(loc)
	for _, job := range s.jobs {
		loop := &jobLoop{scheduler: s, job: job, ctx: ctx, slots: slots}
		s.work.Go(func() { loop.run(start) })
	}
	return nil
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

// Shutdown stops new firings and drains active runs. Queued overlap firings
// are discarded. If ctx expires, Shutdown cancels the active runs and returns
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

// Run starts the scheduler and gracefully drains it when ctx ends. Calling
// Shutdown or Close from another goroutine also unblocks Run.
func (s *Scheduler) Run(ctx context.Context) error {
	if err := s.Start(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	done := s.doneLocked()
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return s.Shutdown(context.WithoutCancel(ctx))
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
}

// One timer loop owns each schedule. Admission and the single queue slot
// share the scheduler's mutex with shutdown, so it cannot miss a new worker.
type jobLoop struct {
	scheduler *Scheduler
	job       Job
	ctx       context.Context
	slots     *conc.Semaphore
	active    bool
	queued    occurrence
}

func (j *jobLoop) run(start time.Time) {
	loc := start.Location()
	at := j.job.Schedule.Next(start)
	if at.IsZero() {
		return
	}
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	for {
		select {
		case <-j.scheduler.stop:
			return
		case <-timer.C:
			// Every replica must use the same claim expiry for this
			// occurrence, even when it coalesces later missed firings.
			o := occurrence{scheduled: at, next: j.job.Schedule.Next(at.In(loc))}
			next := o.next
			now := time.Now().In(loc)
			if !next.IsZero() && !next.After(now) {
				// Several firings are already due. Resume from the current
				// time after admitting just the occurrence that woke us.
				next = j.job.Schedule.Next(now)
			}
			j.fire(o)
			if next.IsZero() {
				return
			}
			at = next
			timer.Reset(time.Until(at))
		}
	}
}

func (j *jobLoop) fire(o occurrence) {
	s := j.scheduler
	s.mu.Lock()
	switch {
	case s.stopping:
		s.mu.Unlock()
	case !j.active || j.job.Overlap == Concurrent:
		j.launch(o)
		s.mu.Unlock()
	case j.job.Overlap == Queue && j.queued.scheduled.IsZero():
		j.queued = o
		s.mu.Unlock()
	default:
		s.mu.Unlock()
		s.observe(Event{Job: j.job.Name, Scheduled: o.scheduled, Outcome: Overlapped})
	}
}

// launch is called with the scheduler lock held. Deferred completion also
// hands off queued work when a job exits its worker with runtime.Goexit.
func (j *jobLoop) launch(o occurrence) {
	j.active = true
	j.scheduler.work.Go(func() {
		defer j.finish()
		j.scheduler.execute(j.ctx, j.job, o.scheduled, o.next, j.slots)
	})
}

func (j *jobLoop) finish() {
	s := j.scheduler
	s.mu.Lock()
	j.active = false
	queued := j.queued
	j.queued = occurrence{}
	if queued.scheduled.IsZero() {
		s.mu.Unlock()
		return
	}
	if !s.stopping {
		j.launch(queued)
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	s.observe(Event{Job: j.job.Name, Scheduled: queued.scheduled, Outcome: Canceled, Err: context.Canceled})
}
