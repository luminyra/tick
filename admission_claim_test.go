package tick

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestOverlapWhileClaimResponseIsDelayed(t *testing.T) {
	const responseLag = 1200 * time.Millisecond
	for _, tc := range []struct {
		name              string
		policy            Overlap
		claimsBeforeReply int32
		secondOutcome     Outcome
		secondStartsAfter time.Duration // Zero for a skipped occurrence.
	}{
		{"skip", Skip, 1, Overlapped, 0},
		// A queued occurrence claims when it fires, not when it starts.
		{"queue", Queue, 2, Succeeded, time.Second + responseLag},
		{"concurrent", Concurrent, 2, Succeeded, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				reply := make(chan struct{})
				events := make(chan Event, 4)
				var claimed atomic.Int32
				s := Scheduler{
					MaxConcurrent: 4,
					Claimer: claimFunc(func(context.Context, string, time.Time) (bool, error) {
						// The store commits immediately. Only the response to
						// the first claim is delayed. All slots are still free.
						if claimed.Add(1) == 1 {
							<-reply
						}
						return true, nil
					}),
					Observe: func(e Event) { events <- e },
				}
				s.Add(Job{Name: "refresh", Schedule: Every(time.Second), Overlap: tc.policy,
					Run: func(context.Context) error { return nil }})
				startScheduler(t, &s)
				defer s.Close()

				waitForTick(time.Second + responseLag)
				if got := claimed.Load(); got != tc.claimsBeforeReply {
					t.Errorf("before the first response, got %d claims, want %d", got, tc.claimsBeforeReply)
				}
				close(reply)
				synctest.Wait()
				if len(events) != 2 {
					t.Fatalf("event count = %d, want 2 scheduled occurrences", len(events))
				}
				var second Event
				for range 2 {
					e := <-events
					if e.Scheduled.Equal(start.Add(2 * time.Second)) {
						second = e
					}
				}
				var wantStart time.Time
				if tc.secondStartsAfter != 0 {
					wantStart = start.Add(tc.secondStartsAfter)
				}
				if second.Outcome != tc.secondOutcome || !second.Started.Equal(wantStart) {
					t.Errorf("second occurrence = %+v, want outcome %v and start %v", second, tc.secondOutcome, wantStart)
				}
			})
		})
	}
}
