package tick

import "time"

// Outcome describes what happened to one scheduled occurrence.
type Outcome int

const (
	Succeeded        Outcome = iota // The job completed successfully.
	Failed                          // Claim or Run failed, panicked, or called runtime.Goexit.
	TimedOut                        // The job exceeded its Timeout.
	Canceled                        // Scheduler shutdown canceled the occurrence.
	Overlapped                      // Skipped by overlap policy or merged with an occurrence waiting for capacity.
	ClaimedElsewhere                // Another replica claimed the occurrence.
)

// Event is delivered to Scheduler.Observe after a run finishes or is skipped.
// Job and Scheduled always identify this occurrence. Err includes both fields
// in a tick log group. The same flat keys are available for convenience and
// follow the errs package's usual precedence for attributes in the cause.
//
// When the job or the Claimer panicked, Err matches a [github.com/luminyra/conc.Panic] holding
// the original value and stack. Its message is a single line naming the
// panic value, and the stack of the goroutine that panicked is its stack
// attribute, so a log record keeps it apart from the message.
type Event struct {
	Job       string // The job name, or for a stored entry its Handler name.
	Entry     string // The ID of a stored entry; empty for a static job.
	Scheduled time.Time
	Started   time.Time     // When Run started; zero if Run was never called.
	Duration  time.Duration // Time spent in Run.
	Outcome   Outcome
	Err       error // Wrapped cause with job and scheduled attributes, if any.
}
