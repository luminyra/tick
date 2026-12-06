package tick

import (
	"encoding"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/errs"
)

var (
	_ encoding.TextMarshaler   = Spec{}
	_ encoding.TextUnmarshaler = (*Spec)(nil)
)

func parseInstant(t *testing.T, value string) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		t.Fatal(err)
	}
	return at
}

func TestCronNext(t *testing.T) {
	for _, tc := range []struct{ expr, after, want string }{
		{"* * * * *", "2025-01-01T12:30:00Z", "2025-01-01T12:31:00Z"},
		{"4/5 0-20/3 23 30,31 dec *", "2025-12-30T23:18:59Z", "2025-12-31T23:00:04Z"},
		{"1-59/17 * * * * *", "2025-01-01T00:00:18.999999999Z", "2025-01-01T00:00:35Z"},
		{"*/2147483647 * * * * *", "2025-01-01T00:00:00Z", "2025-01-01T00:01:00Z"},
		{"0 0 * * 7", "2024-03-02T00:00:00Z", "2024-03-03T00:00:00Z"},
		{"0 0 * * MON/2", "2024-03-02T00:00:00Z", "2024-03-04T00:00:00Z"},
		{"0 0 * * 7/2", "2024-03-02T00:00:00Z", "2024-03-03T00:00:00Z"},
		{"0 0 * * 5-7", "2024-03-02T00:00:00Z", "2024-03-03T00:00:00Z"},
		{"0 0 13 * fRi", "2024-03-08T00:00:00Z", "2024-03-13T00:00:00Z"},
		{"0 0 13 * FRI", "2024-03-13T00:00:00Z", "2024-03-15T00:00:00Z"},
		{"0 0 */1 * MON-FRI", "2024-03-08T00:00:00Z", "2024-03-11T00:00:00Z"},
		{"0 0 */3 * MON", "2024-03-10T12:00:00Z", "2024-03-11T00:00:00Z"},
		{"0 0 29 Feb *", "2024-02-29T00:00:00Z", "2028-02-29T00:00:00Z"},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			got := MustParse(tc.expr).Next(parseInstant(t, tc.after))
			if want := parseInstant(t, tc.want); !got.Equal(want) {
				t.Errorf("Next = %v, want %v", got, want)
			}
		})
	}
}

func TestCronWideStep(t *testing.T) {
	after := parseInstant(t, "2025-01-01T12:34:17Z")
	want := after.Add(time.Minute)
	for _, stride := range []string{"2147483648", "18446744073709551615"} {
		t.Run(stride, func(t *testing.T) {
			spec, err := Parse("17-59/" + stride + " * * * * *")
			if err != nil {
				t.Fatal(err)
			}
			if got := spec.Next(after); !got.Equal(want) {
				t.Errorf("Next(%v) = %v, want %v", after, got, want)
			}
		})
	}
}

func TestCronPresets(t *testing.T) {
	after := parseInstant(t, "2024-03-02T12:30:00Z")
	for expr, want := range map[string]string{
		"@annually": "2025-01-01T00:00:00Z", "@yearly": "2025-01-01T00:00:00Z",
		"@monthly": "2024-04-01T00:00:00Z", "@weekly": "2024-03-03T00:00:00Z",
		"@midnight": "2024-03-03T00:00:00Z", "@daily": "2024-03-03T00:00:00Z",
		"@hourly": "2024-03-02T13:00:00Z",
	} {
		got := MustParse(expr).Next(after)
		if !got.Equal(parseInstant(t, want)) {
			t.Errorf("%s: Next = %v, want %s", expr, got, want)
		}
	}
}

func TestCronSearchLimit(t *testing.T) {
	from := parseInstant(t, "2096-02-29T00:00:00Z")
	for _, schedule := range []*Spec{MustParse("0 0 30 FEB *"), {}} {
		if got := schedule.Next(from); !got.IsZero() {
			t.Errorf("Next = %v, want zero", got)
		}
	}
	// The year 2100 has no leap day. The next one is eight years away.
	if got, want := MustParse("0 0 29 FEB *").Next(from), parseInstant(t, "2104-02-29T00:00:00Z"); !got.Equal(want) {
		t.Errorf("leap day Next = %v, want %v", got, want)
	}
}

func TestCronDST(t *testing.T) {
	for _, tc := range []struct {
		zone, expr, after, want string
	}{
		// Several missing matches collapse onto the change, including a
		// regular match at 03:00. The next call advances past all of them.
		{"America/New_York", "*/15 2-3 * * *", "2024-03-10T01:59:59-05:00", "2024-03-10T03:00:00-04:00"},
		{"America/New_York", "*/15 2-3 * * *", "2024-03-10T03:00:00-04:00", "2024-03-10T03:15:00-04:00"},
		{"Australia/Sydney", "30 2 * * *", "2024-10-05T12:00:00+10:00", "2024-10-06T03:00:00+11:00"},
		// Date() can choose either occurrence of a repeated time. Start
		// before, on and during the second occurrence on opposite hemispheres.
		{"America/New_York", "30 1 * * *", "2024-11-03T00:00:00-04:00", "2024-11-03T01:30:00-04:00"},
		{"America/New_York", "*/15 * * * *", "2024-11-03T01:45:00-04:00", "2024-11-03T02:00:00-05:00"},
		{"America/New_York", "* * * * * *", "2024-11-03T01:00:00-05:00", "2024-11-03T02:00:00-05:00"},
		{"Australia/Sydney", "30 2 * * *", "2024-04-07T01:00:00+11:00", "2024-04-07T02:30:00+11:00"},
		{"Australia/Sydney", "30 2 * * *", "2024-04-07T02:30:00+11:00", "2024-04-08T02:30:00+10:00"},
		{"Australia/Sydney", "*/15 * * * *", "2024-04-07T02:10:00+10:00", "2024-04-07T03:00:00+10:00"},
		// Half-hour and whole-day jumps also use the period boundary.
		{"Australia/Lord_Howe", "10 2 * * *", "2024-10-06T01:55:00+10:30", "2024-10-06T02:30:00+11:00"},
		{"Pacific/Apia", "30 14 30 DEC *", "2011-12-29T23:00:00-10:00", "2011-12-31T00:00:00+14:00"},
	} {
		t.Run(tc.zone+"/"+tc.after, func(t *testing.T) {
			loc, err := time.LoadLocation(tc.zone)
			if err != nil {
				t.Fatal(err)
			}
			after := parseInstant(t, tc.after).In(loc)
			got := MustParse(tc.expr).Next(after)
			if !got.Equal(parseInstant(t, tc.want)) || got.Location() != loc {
				t.Fatalf("Next(%v) = %v (%v), want %s in %s", after, got, got.Location(), tc.want, tc.zone)
			}
		})
	}
}

func TestCronParseErrors(t *testing.T) {
	const sixFields = "\t0  \u20030\t0 0   0  0\u3000\t"
	for _, tc := range []struct {
		input, field string
		pos          int64
	}{
		{"", "expression", 0}, {" * *  *\t*", "expression", 9}, {"  @every 2s", "expression", 2},
		{"60 * * * *", "minute", 0}, {"* 24 * * *", "hour", 2}, {"* * 0 * *", "day", 4},
		{"0 1 1 L * *", "day", 6}, {"* * 3W * *", "day", 4}, {"* * * * Mon#1", "weekday", 8},
		{"* * * jan,wat *", "month", 10}, {"* * * * 8", "weekday", 8},
		{"* * * * 4-2", "weekday", 10}, {"* * * * MON-", "weekday", 12},
		{"* * * * 2,", "weekday", 10}, {"2//3 * * * *", "minute", 2},
		{"*/0 * * * *", "minute", 2}, {"*/ * * * *", "minute", 2},
		{"0\u20030 * * 3-6/hey", "weekday", 14},
		{sixFields + "0 0   ", "expression", int64(len(sixFields))},
		{"*/18446744073709551616 * * * *", "minute", 2},
	} {
		t.Run(tc.input, func(t *testing.T) {
			sched, err := Parse(tc.input)
			if err == nil || sched != nil {
				t.Fatalf("Parse(%q) = %v, %v", tc.input, sched, err)
			}
			field, fOK := errs.Key[string]("field").From(err)
			pos, pOK := errs.Key[int64]("position").From(err)
			if !fOK || !pOK || field != tc.field || pos != tc.pos {
				t.Errorf("field %q position %v, want %q at %d", field, pos, tc.field, tc.pos)
			}
		})
	}
	defer func() {
		if recover() == nil {
			t.Error("MustParse accepted an invalid expression")
		}
	}()
	MustParse("invalid")
}

func TestCronText(t *testing.T) {
	s := MustParse("  @daily  ")
	if err := s.UnmarshalText([]byte("@nope")); err == nil {
		t.Fatal("expected an error")
	}
	check := func(want string) {
		t.Helper()
		got, err := s.MarshalText()
		if err != nil || string(got) != want {
			t.Fatalf("MarshalText = %q, %v; want %q", got, err, want)
		}
	}
	check("@daily")
	if err := s.UnmarshalText([]byte("  */5 1-3 * * *")); err != nil {
		t.Fatal(err)
	}
	check("*/5 1-3 * * *")

	if _, err := (Spec{}).MarshalText(); err == nil {
		t.Fatal("uninitialized Spec marshaled successfully")
	}
}

func FuzzParse(f *testing.F) {
	for _, seed := range []string{
		"", "  ", "@midnight", "@every 1h", "* * * * * *", "1/7 */5 0-8 * jan,DEC sat",
		"0 0 30 Feb *", "1-2,5/0 * * * *", "*/999999999999999 * * * *", "\xff * * * *",
	} {
		f.Add(seed)
	}
	after := time.Date(2024, 2, 29, 13, 17, 53, 999, time.UTC)
	f.Fuzz(func(t *testing.T, expr string) {
		s, err := Parse(expr)
		if err != nil {
			if s != nil {
				t.Fatalf("invalid expression returned a schedule")
			}
			return
		}
		b, err := s.MarshalText()
		if err != nil || string(b) != strings.TrimSpace(expr) {
			t.Fatalf("MarshalText = %q, %v", b, err)
		}
		var parsed Spec
		if err := parsed.UnmarshalText(b); err != nil || parsed != *s {
			t.Fatalf("text round-trip changed the schedule: %v", err)
		}
		if next := s.Next(after); !next.IsZero() && !next.After(after) {
			t.Fatalf("Next(%v) = %v", after, next)
		}
	})
}
