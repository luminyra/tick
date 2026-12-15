package tick

import (
	"context"
	"time"
)

// A Claimer arbitrates individual scheduled runs across scheduler replicas.
// Implementations must be safe for concurrent use.
//
// Deduplication requires each job's Schedule to produce the same instants on
// every replica, because the key includes the scheduled instant. [Every],
// [Daily], [Weekly], [Once] and [Spec] do so when the replicas use the same
// location. A custom Schedule must ensure it too, for example by deriving
// instants from absolute time rather than from the scheduler's start.
//
// A claim covers one occurrence. It does not keep another replica from
// running the next occurrence while this one is still running, whatever the
// job's [Overlap] policy, unless the Claimer also implements [Holder].
type Claimer interface {
	// Claim atomically claims key until at least expires. It returns true to
	// the winner and false if another replica already holds the claim. The
	// key is the job name, an @, and the scheduled instant in UTC (RFC 3339
	// with fractional seconds when needed). A claim survives job completion.
	//
	// Check expires against the store's clock as part of the atomic claim.
	// Return an error if that window has closed: an earlier winner's record
	// may already have expired. A client can arrive late even when it sent its
	// request on time.
	Claim(ctx context.Context, key string, expires time.Time) (bool, error)
}

// A Holder is an optional extension of a [Claimer] that keeps the runs of a
// job from overlapping across replicas. When Scheduler.Claimer also
// implements Holder, a job with [Skip] overlap and a positive Job.Timeout
// holds a lease on its name for each run: after winning the claim for an
// occurrence and a concurrency slot, the replica calls Hold just before the
// job starts, and skips the occurrence, reporting [Overlapped], if another
// replica still holds the lease. Other jobs, and Claimers that do not
// implement Holder, behave as before.
//
// The lease lasts for the job's Timeout, which bounds the run, so it needs no
// renewal: expires is the local time when Hold is called plus Job.Timeout.
// The scheduler calls release when the run ends however it ends, including a
// failure, a panic or a timeout. If the replica crashes, or release fails,
// the lease lapses at expires and another replica takes over from the next
// occurrence. This relies on the replicas' clocks agreeing to well within
// the Timeout, and on the job returning once its context ends.
//
// The job argument is the job name, or for a stored [Entry] its Handler
// name, a slash and its ID, so each entry holds its own lease.
type Holder interface {
	// Hold acquires the lease on job until expires and returns ok if no
	// other holder's lease on job is still in force; otherwise it returns
	// false. The check and the acquisition must be one atomic operation in
	// the shared store. release gives the lease up early; the scheduler calls
	// it exactly once after a successful Hold and logs its error, if any.
	// Hold returns an error, and no lease, when the store fails; the
	// occurrence then reports Failed.
	Hold(ctx context.Context, job string, expires time.Time) (release func(context.Context) error, ok bool, err error)
}
