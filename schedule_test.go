package tick

import (
	"testing"
	"time"
)

func TestEveryAndOnce(t *testing.T) {
	at := parseInstant(t, "2026-12-06T12:34:56.789Z")
	if got := Every(17 * time.Nanosecond).Next(at); !got.Equal(at.Add(17 * time.Nanosecond)) {
		t.Errorf("Every(17ns).Next(%v) = %v", at, got)
	}
	s := Once(at)
	if got := s.Next(at.Add(-time.Nanosecond)); !got.Equal(at) {
		t.Errorf("Once.Next before the event = %v, want %v", got, at)
	}
	for _, after := range []time.Time{at, at.Add(time.Nanosecond)} {
		if got := s.Next(after); !got.IsZero() {
			t.Errorf("Once.Next(%v) = %v, want zero", after, got)
		}
	}
}

func TestCalendarSchedules(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		rule        Schedule
		after, want string
	}{
		{Daily(2, 30), "2024-03-10T00:00:00-05:00", "2024-03-10T03:00:00-04:00"},
		{Weekly(time.Sunday, 1, 15), "2024-11-02T20:00:00-04:00", "2024-11-03T01:15:00-04:00"},
		{Weekly(time.Sunday, 1, 15), "2024-11-03T01:15:00-04:00", "2024-11-10T01:15:00-05:00"},
	} {
		after := parseInstant(t, tc.after).UTC()
		// Value types as well as pointers can implement Schedule.
		rule := In(loc, struct{ Schedule }{tc.rule})
		if got := rule.Next(after); !got.Equal(parseInstant(t, tc.want)) || got.Location() != loc {
			t.Errorf("Next(%v) = %v, want %v in %v", after, got, tc.want, loc)
		}
	}
}

func TestInvalidSchedulesPanic(t *testing.T) {
	for _, build := range []func(){
		func() { Every(0) }, func() { Every(-time.Second) },
		func() { Daily(-1, 0) }, func() { Daily(24, 0) },
		func() { Daily(0, -1) }, func() { Daily(0, 60) },
		func() { Weekly(-1, 0, 0) }, func() { Weekly(7, 0, 0) },
		func() { In(nil, Daily(0, 0)) }, func() { In(time.UTC, nil) },
		func() { In(time.UTC, (*Spec)(nil)) }, func() { In(time.UTC, scheduleFunc(nil)) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("invalid schedule accepted")
				}
			}()
			build()
		}()
	}
}
