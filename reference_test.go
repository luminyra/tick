package tick_test

import (
	"bufio"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/tick"
)

// testdata/cron_reference.tsv holds Next sequences recorded from robfig/cron
// v3.0.1, an independent implementation, for the start time below. Each line
// is zone, expression and up to 64 RFC 3339 times. robfig stops searching five
// years ahead, so a shorter line means it found no later time within that span.
func TestNextMatchesReference(t *testing.T) {
	f, err := os.Open("testdata/cron_reference.tsv")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	lines := bufio.NewScanner(f)
	cases := 0
	for lines.Scan() {
		zone, rest, _ := strings.Cut(lines.Text(), "\t")
		expr, times, _ := strings.Cut(rest, "\t")
		cases++
		t.Run(zone+"/"+expr, func(t *testing.T) {
			loc, err := time.LoadLocation(zone)
			if err != nil {
				t.Fatal(err)
			}
			schedule := tick.MustParse(expr)
			after := time.Date(2023, 12, 27, 16, 35, 47, 999999999, loc)
			for field := range strings.FieldsSeq(times) {
				want, err := time.Parse(time.RFC3339, field)
				if err != nil {
					t.Fatal(err)
				}
				got := schedule.Next(after)
				if !got.Equal(want) {
					t.Fatalf("Next(%v) = %v, reference %v", after, got, want)
				}
				after = got
			}
			// tick searches eight years, enough to bridge the leap day skipped in 2100.
			if got := schedule.Next(after); !got.IsZero() && got.Sub(after) <= 5*365*24*time.Hour && len(strings.Fields(times)) < 64 {
				t.Fatalf("Next(%v) = %v, but the reference found nothing within five years", after, got)
			}
		})
	}
	if err := lines.Err(); err != nil || cases != 30 {
		t.Fatalf("read %d cases: %v", cases, err)
	}
}

// Inside a daylight saving transition tick coalesces a skipped time to the
// end of the gap and runs a repeated time once. robfig/cron instead skips to
// the next day and runs a repeated time twice; its results are pinned in the
// comments so the intentional difference stays visible.
func TestNextAcrossDST(t *testing.T) {
	for _, tc := range []struct{ zone, expr, after, want string }{
		{"America/New_York", "30 2 * * *", "2024-03-10T01:55:00-05:00", "2024-03-10T03:00:00-04:00"}, // robfig: 2024-03-11T02:30:00-04:00
		{"America/New_York", "30 1 * * *", "2024-11-03T01:30:00-04:00", "2024-11-04T01:30:00-05:00"}, // robfig: 2024-11-03T01:30:00-05:00
		{"Australia/Sydney", "30 2 * * *", "2024-10-06T01:55:00+10:00", "2024-10-06T03:00:00+11:00"}, // robfig: 2024-10-07T02:30:00+11:00
		{"Australia/Sydney", "30 2 * * *", "2024-04-07T02:30:00+11:00", "2024-04-08T02:30:00+10:00"}, // robfig: 2024-04-07T02:30:00+10:00
		{"America/New_York", "0 9 * * *", "2024-03-09T10:00:00-05:00", "2024-03-10T09:00:00-04:00"},  // same as robfig
		{"Australia/Sydney", "0 9 * * *", "2024-04-06T10:00:00+11:00", "2024-04-07T09:00:00+10:00"},  // same as robfig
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
			if got := tick.MustParse(tc.expr).Next(after.In(loc)).Format(time.RFC3339); got != tc.want {
				t.Errorf("Next = %s, want %s", got, tc.want)
			}
		})
	}
}
