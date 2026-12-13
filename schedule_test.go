package tick

import (
	"testing"
	"time"
)

func TestEveryAndOnce(t *testing.T) {
	at := parseInstant(t, "2026-12-06T12:34:56.789Z")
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

func TestEveryAlignsToAbsoluteGrid(t *testing.T) {
	sgt := time.FixedZone("SGT", 8*3600)
	for _, tc := range []struct {
		every time.Duration
		after string
		want  string
	}{
		{time.Second, "2026-12-06T12:34:56.789Z", "2026-12-06T12:34:57Z"},
		{time.Second, "2026-12-06T12:34:56Z", "2026-12-06T12:34:57Z"}, // strictly after a grid point
		{10 * time.Minute, "2026-12-06T12:34:56Z", "2026-12-06T12:40:00Z"},
		{10 * time.Minute, "2026-12-06T12:40:00Z", "2026-12-06T12:50:00Z"},
		// Intervals that do not divide a day are still multiples since the
		// zero time, so every caller agrees on them.
		{7 * time.Minute, "2026-12-06T12:34:56Z", "2026-12-06T12:41:00Z"},
		{90 * time.Second, "2026-12-06T12:34:56Z", "2026-12-06T12:36:00Z"},
		{17 * time.Nanosecond, "2026-12-06T12:34:56.789Z", "2026-12-06T12:34:56.789000015Z"},
		// A day runs at midnight UTC whatever the argument's location.
		{24 * time.Hour, "2026-12-06T12:34:56+08:00", "2026-12-07T00:00:00Z"},
		{24 * time.Hour, "2026-12-06T07:00:00+08:00", "2026-12-06T00:00:00Z"},
	} {
		after := parseInstant(t, tc.after)
		got := Every(tc.every).Next(after)
		if want := parseInstant(t, tc.want); !got.Equal(want) {
			t.Errorf("Every(%v).Next(%v) = %v, want %v", tc.every, after, got, want)
		}
		if inSGT := Every(tc.every).Next(after.In(sgt)); !inSGT.Equal(got) {
			t.Errorf("Every(%v).Next in SGT = %v, want %v", tc.every, inSGT, got)
		}
	}
}

func TestEveryAgreesAcrossStarts(t *testing.T) {
	// Replicas starting at different moments within one interval compute
	// identical instants. A monotonic clock reading does not change them.
	rule := Every(10 * time.Second)
	now := time.Now()
	if got, want := rule.Next(now), rule.Next(now.Round(0)); got != want {
		t.Errorf("Next with a monotonic reading = %v, want %v", got, want)
	}
	window := now.Truncate(10 * time.Second)
	want := window.Add(10 * time.Second)
	for _, offset := range []time.Duration{0, time.Nanosecond, 1500 * time.Millisecond, 10*time.Second - time.Nanosecond} {
		if got := rule.Next(window.Add(offset)); got != want {
			t.Errorf("start +%v: Next = %v, want %v", offset, got, want)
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
