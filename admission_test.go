package tick

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestConcurrentCoalescesWhileWaitingForSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := time.Now()
		release := make(chan struct{})
		starts := make(chan time.Time, 64)
		s := Scheduler{MaxConcurrent: 1}
		s.Add(Job{Name: "export", Schedule: Every(time.Second), Overlap: Concurrent, Run: func(context.Context) error {
			starts <- time.Now()
			<-release
			return nil
		}})
		startScheduler(t, &s)
		defer s.Close()
		waitForTick(60500 * time.Millisecond)
		close(release)
		synctest.Wait()
		if n := len(starts); n != 2 {
			t.Fatalf("after releasing the first run, got %d starts, want the original and one waiting run", n)
		}
		first, second := <-starts, <-starts
		if !first.Equal(base.Add(time.Second)) || !second.Equal(time.Now()) {
			t.Fatalf("starts at %v and %v", first, second)
		}
		// Admission at 60.5s resumes on the interval grid, at 61s.
		waitForTick(499 * time.Millisecond)
		if len(starts) != 0 {
			t.Fatal("replayed a missed firing instead of advancing from admission")
		}
		waitForTick(time.Millisecond)
		if len(starts) != 1 || !(<-starts).Equal(base.Add(61*time.Second)) {
			t.Fatal("did not resume at the next interval after admission")
		}
	})
}

func TestConcurrentUsesFreeSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := Scheduler{MaxConcurrent: 2}
		started := make(chan struct{}, 3)
		s.Add(Job{Name: "parallel", Schedule: Every(time.Second), Overlap: Concurrent, Run: func(ctx context.Context) error {
			started <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}})
		startScheduler(t, &s)
		waitForTick(20 * time.Second)
		if len(started) != 2 {
			t.Errorf("got %d concurrent executions, want both slots in use", len(started))
		}
		s.Close()
		if len(started) != 2 {
			t.Errorf("Close started a waiting occurrence")
		}
	})
}

// An already-claimed occurrence can reach the semaphore out of order when
// the store delays a response. Merge it with the one waiter both before
// and after the waiter is admitted.
func TestDelayedClaimDoesNotReplayQuotaBacklog(t *testing.T) {
	for _, releaseAfterSlot := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			heldSlot := make(chan struct{})
			heldResponse := make(chan struct{})
			first := base.Add(time.Second)
			firstKey := "work@" + first.UTC().Format(time.RFC3339Nano)
			events := make(chan Event, 8)
			s := Scheduler{
				MaxConcurrent: 1,
				Observe:       func(e Event) { events <- e },
				Claimer: claimFunc(func(_ context.Context, key string, _ time.Time) (bool, error) {
					if key == firstKey {
						<-heldResponse
					}
					return true, nil
				}),
			}
			s.Add(Job{Name: "hold", Schedule: Once(base.Add(time.Millisecond)), Run: func(context.Context) error {
				<-heldSlot
				return nil
			}}, Job{Name: "work", Schedule: Every(time.Second), Overlap: Concurrent, Run: func(context.Context) error {
				return nil
			}})
			startScheduler(t, &s)
			waitForTick(3500 * time.Millisecond)
			// The second firing is waiting for the only slot at this point.
			if releaseAfterSlot {
				close(heldSlot)
				synctest.Wait()
				close(heldResponse)
			} else {
				close(heldResponse)
				synctest.Wait()
				close(heldSlot)
			}
			synctest.Wait()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			close(events)
			var skipped, merged, ran int
			for e := range events {
				if e.Job != "work" {
					continue
				}
				switch {
				case e.Scheduled.Equal(first) && e.Outcome == Overlapped && e.Started.IsZero():
					skipped++
				case e.Scheduled.Equal(base.Add(3*time.Second)) && e.Outcome == Overlapped && e.Started.IsZero():
					merged++ // fired while the second occurrence waited for the slot
				case e.Scheduled.Equal(base.Add(2*time.Second)) && e.Outcome == Succeeded:
					ran++
				default:
					t.Fatalf("unexpected event %+v", e)
				}
			}
			if skipped != 1 || merged != 1 || ran != 1 {
				t.Fatalf("release after slot=%v: skipped %d, merged %d, ran %d", releaseAfterSlot, skipped, merged, ran)
			}
		})
	}
}

func TestLateTimerAfterSlotAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := time.Now()
		release := make(chan struct{})
		wake := make(chan struct{})
		starts := make(chan time.Time, 4)
		rule := schedulerRule(func(after time.Time) time.Time {
			if after.Equal(base.Add(3 * time.Second)) {
				<-wake // The slot becomes available before this firing is dispatched.
			}
			return after.Add(time.Second)
		})
		var merged []time.Time
		s := Scheduler{MaxConcurrent: 1, Observe: func(e Event) {
			if e.Outcome == Overlapped {
				merged = append(merged, e.Scheduled)
			}
		}}
		s.Add(Job{Name: "late", Schedule: rule, Overlap: Concurrent, Run: func(context.Context) error {
			starts <- time.Now()
			<-release
			return nil
		}})
		startScheduler(t, &s)
		waitForTick(3500 * time.Millisecond)
		close(release)
		synctest.Wait()
		close(wake)
		synctest.Wait()
		if n := len(starts); n != 2 {
			t.Errorf("late timer replayed a firing: %d runs, want 2", n)
		}
		// The late firing is merged with the admitted run and reported.
		if len(merged) != 1 || !merged[0].Equal(base.Add(3*time.Second)) {
			t.Errorf("Overlapped events for %v, want one for the late firing at 3s", merged)
		}
		waitForTick(time.Second)
		if n := len(starts); n != 3 {
			t.Errorf("scheduler did not resume after coalescing: %d runs, want 3", n)
		}
		s.Close()
	})
}
