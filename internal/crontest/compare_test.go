// Package crontest checks the calendar engine against an independent parser
// and scheduler. This module keeps the reference library out of tick's go.mod.
package crontest

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/luminyra/tick"
	"github.com/robfig/cron/v3"
)

var reference = cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

func TestNextAgainstRobfig(t *testing.T) {
	for _, zone := range []string{"UTC", "America/New_York", "Australia/Sydney"} {
		loc, err := time.LoadLocation(zone)
		if err != nil {
			t.Fatal(err)
		}
		for _, expr := range []string{
			"* * * * *", "0 9-17/2 * * Mon-Fri", "10,35,47 14 13 * Fri",
			"5/13 4-55/3 17 * Jan,Feb,Dec *", "0 8 */2 * Tue", "@monthly",
			"0 8 29 feb *", "0 0 30 2 *", "0 7 * * MON/2",
			// robfig parses strides with strconv.Atoi. Its largest valid
			// stride depends on the architecture running the test.
			"17-59/" + strconv.Itoa(math.MaxInt) + " * * * * *",
		} {
			t.Run(zone+"/"+expr, func(t *testing.T) {
				wantSchedule, err := reference.Parse(expr)
				if err != nil {
					t.Fatal(err)
				}
				gotSchedule := tick.MustParse(expr)
				after := time.Date(2023, 12, 27, 16, 35, 47, 999999999, loc)
				for range 64 {
					got, want := gotSchedule.Next(after), wantSchedule.Next(after)
					// robfig gives up after five years. tick searches eight,
					// enough to bridge the leap day skipped in 2100.
					if want.IsZero() && !got.IsZero() && got.Sub(after) > 5*365*24*time.Hour {
						break
					}
					if !got.Equal(want) {
						t.Fatalf("Next(%v) = %v, robfig returned %v", after, got, want)
					}
					if got.IsZero() {
						break
					}
					after = got
				}
			})
		}
	}
}

// Outside the changed hour both engines agree. Inside it, tick coalesces a gap
// at the transition and runs a repeated time only once. Pin both results so a
// change in either implementation is visible.
func TestDSTAgainstRobfig(t *testing.T) {
	for _, tc := range []struct {
		zone, expr, after, tickNext, robfigNext string
	}{
		{"America/New_York", "30 2 * * *", "2024-03-10T01:55:00-05:00", "2024-03-10T03:00:00-04:00", "2024-03-11T02:30:00-04:00"},
		{"America/New_York", "30 1 * * *", "2024-11-03T01:30:00-04:00", "2024-11-04T01:30:00-05:00", "2024-11-03T01:30:00-05:00"},
		{"Australia/Sydney", "30 2 * * *", "2024-10-06T01:55:00+10:00", "2024-10-06T03:00:00+11:00", "2024-10-07T02:30:00+11:00"},
		{"Australia/Sydney", "30 2 * * *", "2024-04-07T02:30:00+11:00", "2024-04-08T02:30:00+10:00", "2024-04-07T02:30:00+10:00"},
		{"America/New_York", "0 9 * * *", "2024-03-09T10:00:00-05:00", "2024-03-10T09:00:00-04:00", "2024-03-10T09:00:00-04:00"},
		{"Australia/Sydney", "0 9 * * *", "2024-04-06T10:00:00+11:00", "2024-04-07T09:00:00+10:00", "2024-04-07T09:00:00+10:00"},
	} {
		t.Run(tc.zone+"/"+tc.after, func(t *testing.T) {
			loc, err := time.LoadLocation(tc.zone)
			if err != nil {
				t.Fatal(err)
			}
			after, err := time.Parse(time.RFC3339, tc.after)
			if err != nil {
				t.Fatal(err)
			}
			ref, err := reference.Parse(tc.expr)
			if err != nil {
				t.Fatal(err)
			}
			for _, oracle := range []struct {
				name     string
				schedule cron.Schedule
				want     string
			}{{"tick", tick.MustParse(tc.expr), tc.tickNext}, {"robfig", ref, tc.robfigNext}} {
				got := oracle.schedule.Next(after.In(loc)).Format(time.RFC3339)
				if got != oracle.want {
					t.Errorf("%s Next = %s, want %s", oracle.name, got, oracle.want)
				}
			}
		})
	}
}
