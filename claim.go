package tick

import (
	"context"
	"time"
)

// A Claimer arbitrates individual scheduled runs across scheduler replicas.
// Implementations must be safe for concurrent use.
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
