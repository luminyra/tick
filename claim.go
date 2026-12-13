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
