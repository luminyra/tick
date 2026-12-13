package tick

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Count admissions at a store that forgets each key exactly at its expiry.
// Record even stale requests so a test can detect a scheduler that sent one.
type expiryStore struct {
	mu      sync.Mutex
	expires map[string]time.Time
	valid   func(key string, expires time.Time)
}

func (s *expiryStore) claim(_ context.Context, key string, expires time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.valid(key, expires)
	if time.Now().Before(s.expires[key]) {
		return false, nil
	}
	s.expires[key] = expires
	return true, nil
}

func checkExpiredOccurrence(t *testing.T, events chan Event, at time.Time) {
	t.Helper()
	var ran, expired int
	for len(events) > 0 {
		e := <-events
		if !e.Scheduled.Equal(at) {
			continue
		}
		switch e.Outcome {
		case Succeeded:
			ran++
		case Failed:
			expired++
			if !e.Started.IsZero() || e.Err == nil || !strings.Contains(e.Err.Error(), "expired") {
				t.Errorf("expired occurrence: %+v", e)
			}
			checkRunError(t, e)
		default:
			t.Errorf("unexpected outcome: %+v", e)
		}
	}
	if ran != 1 || expired != 1 {
		t.Errorf("occurrence %v ran %d times and expired %d times, want one of each", at, ran, expired)
	}
}

func TestClaimAfterMissedFirings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		at := start.Add(time.Second)
		key := "job@" + at.UTC().Format(time.RFC3339Nano)
		store := expiryStore{expires: make(map[string]time.Time), valid: func(k string, expires time.Time) {
			if k == key && !expires.Equal(at.Add(time.Second)) {
				t.Errorf("same key %s expires at %s on slow replica, want %s", k, expires, at.Add(time.Second))
			}
		}}
		events := make(chan Event, 16)
		for replica := range 2 {
			s := &Scheduler{Claimer: claimFunc(store.claim), Observe: func(e Event) { events <- e }}
			rule := schedulerRule(func(after time.Time) time.Time {
				// Both replicas share a one-second grid. One sleeps through
				// the entire claim window for its first firing.
				if replica == 1 && after.Equal(start) {
					time.Sleep(3500 * time.Millisecond)
				}
				return after.Truncate(time.Second).Add(time.Second)
			})
			s.Add(Job{Name: "job", Schedule: rule, Run: func(context.Context) error { return nil }})
			startScheduler(t, s)
			defer s.Close()
		}
		waitForTick(3500 * time.Millisecond)
		checkExpiredOccurrence(t, events, at)
	})
}

// A queued occurrence claims when it fires, inside its claim window, even
// though it starts long after the window has ended.
func TestQueuedOccurrenceClaimsWhenItFires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		second := start.Add(2 * time.Second)
		store := expiryStore{expires: make(map[string]time.Time), valid: func(key string, expires time.Time) {
			if !time.Now().Before(expires) {
				t.Errorf("scheduler tried to claim %s after expiry %s", key, expires)
			}
		}}
		events := make(chan Event, 16)
		for replica := range 2 {
			s := &Scheduler{Claimer: claimFunc(store.claim), Observe: func(e Event) { events <- e }}
			s.Add(Job{Name: "job", Schedule: Every(time.Second), Overlap: Queue, Run: func(context.Context) error {
				if replica == 0 && time.Now().Equal(start.Add(time.Second)) {
					// Replica 0 is still busy when the second firing comes due.
					time.Sleep(3500 * time.Millisecond)
				}
				return nil
			}})
			startScheduler(t, s)
			defer s.Close()
		}
		waitForTick(4500 * time.Millisecond)
		var ran, lost int
		for len(events) > 0 {
			e := <-events
			if !e.Scheduled.Equal(second) {
				continue
			}
			switch e.Outcome {
			case Succeeded:
				ran++
			case ClaimedElsewhere:
				lost++
			default:
				t.Errorf("unexpected outcome: %+v", e)
			}
		}
		if ran != 1 || lost != 1 {
			t.Errorf("second occurrence ran %d times and lost %d claims, want one of each", ran, lost)
		}
	})
}

// Replicas started at different moments must agree on every interval
// occurrence, or each one wins its own claim and the job runs once per
// replica.
func TestEveryClaimAcrossStaggeredReplicas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Second
		store := &expiryStore{expires: make(map[string]time.Time), valid: func(string, time.Time) {}}
		var mu sync.Mutex
		outcomes := make(map[int64][]Outcome) // keyed by UnixNano
		first := time.Now().Truncate(interval).Add(interval)
		var replicas []*Scheduler
		for _, delay := range []time.Duration{0, 1500 * time.Millisecond, 10800 * time.Millisecond} {
			time.Sleep(delay)
			s := &Scheduler{Claimer: claimFunc(store.claim), Observe: func(e Event) {
				mu.Lock()
				defer mu.Unlock()
				outcomes[e.Scheduled.UnixNano()] = append(outcomes[e.Scheduled.UnixNano()], e.Outcome)
			}}
			s.Add(Job{Name: "relay", Schedule: Every(interval), Run: func(context.Context) error { return nil }})
			startScheduler(t, s)
			replicas = append(replicas, s)
		}
		time.Sleep(first.Add(5*interval + interval/2).Sub(time.Now()))
		synctest.Wait()
		for _, s := range replicas {
			s.Close()
		}

		// The third replica starts after the first occurrence.
		if len(outcomes) != 6 {
			t.Fatalf("got %d distinct occurrences, want 6: %v", len(outcomes), outcomes)
		}
		for k := range 6 {
			at := first.Add(time.Duration(k) * interval)
			want := 3
			if k == 0 {
				want = 2
			}
			var ran, elsewhere int
			for _, o := range outcomes[at.UnixNano()] {
				switch o {
				case Succeeded:
					ran++
				case ClaimedElsewhere:
					elsewhere++
				default:
					t.Errorf("occurrence %v: unexpected outcome %v", at, o)
				}
			}
			if ran != 1 || elsewhere != want-1 {
				t.Errorf("occurrence %v ran %d times, %d claimed elsewhere, want 1 and %d", at, ran, elsewhere, want-1)
			}
		}
	})
}
