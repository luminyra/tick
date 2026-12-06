package tick

import (
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/errs"
)

const (
	second = iota
	minute
	hour
	monthDay
	month
	weekDay
)

type fieldDef struct {
	name     string
	min, max int
	names    []string
}

var cronFields = [...]fieldDef{
	{name: "second", max: 59},
	{name: "minute", max: 59},
	{name: "hour", max: 23},
	{name: "day", min: 1, max: 31},
	{name: "month", min: 1, max: 12, names: strings.Fields("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC")},
	{name: "weekday", max: 7, names: strings.Fields("SUN MON TUE WED THU FRI SAT")},
}

var presets = map[string]string{
	"@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *",
	"@monthly": "0 0 1 * *", "@weekly": "0 0 * * 0",
	"@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@hourly": "0 * * * *",
}

type fieldSet struct {
	values uint64
	star   bool // A bare wildcard (or */1) changes how day and weekday combine.
}

func (f fieldSet) has(n int) bool { return f.values&(uint64(1)<<n) != 0 }

// Spec is a parsed five- or six-field cron expression. Its zero value has no
// scheduled times. A Spec can be shared by readers after parsing.
type Spec struct {
	fields [6]fieldSet
	text   string
}

// Parse accepts minute, hour, day of month, month and weekday fields, with an
// optional leading seconds field. It also accepts the standard calendar presets.
// Errors carry the field name and the zero-based byte position in the input.
func Parse(expr string) (*Spec, error) {
	source := strings.TrimSpace(expr)
	if strings.HasPrefix(source, "@") {
		expanded, ok := presets[source]
		if !ok {
			return nil, parseError("expression", strings.Index(expr, source), "unknown preset")
		}
		expr = expanded
	}
	// Save byte offsets along with the fields. The count determines whether
	// the first field represents seconds or minutes.
	type token struct {
		text string
		pos  int
	}
	tokens := make([]token, 0, len(cronFields))
	pos := 0
	for field := range strings.FieldsSeq(expr) {
		pos += strings.Index(expr[pos:], field)
		if len(tokens) == len(cronFields) {
			return nil, parseError("expression", pos, "unexpected seventh field")
		}
		tokens = append(tokens, token{field, pos})
		pos += len(field)
	}
	if len(tokens) < 5 {
		return nil, parseError("expression", len(expr), "expected five or six fields")
	}

	s := &Spec{text: source}
	s.fields[second].values = 1 // A five-field expression fires on the minute.
	for i, tok := range tokens {
		index := len(s.fields) - len(tokens) + i
		set, err := parseField(cronFields[index], tok.text, tok.pos)
		if err != nil {
			return nil, err
		}
		s.fields[index] = set
	}
	return s, nil
}

func parseError(field string, pos int, reason string) error {
	return errs.New(fmt.Sprintf("tick: %s at byte %d: %s", field, pos, reason),
		slog.String("field", field), slog.Int("position", pos))
}

func parseField(def fieldDef, token string, pos int) (fieldSet, error) {
	var set fieldSet
	for part := range strings.SplitSeq(token, ",") {
		base, stride, stepped := strings.Cut(part, "/")
		step := 1
		if stepped {
			n, err := strconv.ParseUint(stride, 10, 64)
			if err != nil || n == 0 {
				return set, parseError(def.name, pos+len(base)+1, "expected a positive step")
			}
			step = int(min(n, uint64(def.max+1)))
		}

		lo, hi := def.min, def.max
		if base == "*" {
			set.star = set.star || step == 1
		} else {
			first, last, ranged := strings.Cut(base, "-")
			var ok bool
			if lo, ok = def.value(first); !ok {
				return set, parseError(def.name, pos, "invalid value")
			}
			switch {
			case ranged:
				if hi, ok = def.value(last); !ok || hi < lo {
					return set, parseError(def.name, pos+len(first)+1, "invalid range end")
				}
			case !stepped:
				hi = lo
			case def.name == "weekday":
				// N/step runs through Saturday. Include the Sunday alias
				// only when the expression explicitly uses 7.
				hi = max(lo, int(time.Saturday))
			}
		}
		for n := lo; n <= hi; n += step {
			set.values |= uint64(1) << n
		}
		pos += len(part) + 1
	}
	// Day 7 is a numeric alias for Sunday. Normalize after expanding ranges.
	if def.name == "weekday" && set.has(7) {
		set.values |= 1
		set.values &^= 1 << 7
	}
	return set, nil
}

func (d fieldDef) value(token string) (int, bool) {
	for i, name := range d.names {
		if len(token) == len(name) && strings.EqualFold(token, name) {
			return d.min + i, true
		}
	}
	n, err := strconv.ParseUint(token, 10, 31)
	return int(n), err == nil && int(n) >= d.min && int(n) <= d.max
}

// MustParse calls Parse and panics if the expression is invalid.
func MustParse(expr string) *Spec {
	s, err := Parse(expr)
	if err != nil {
		panic(err)
	}
	return s
}

// MarshalText returns the expression with leading and trailing space removed.
func (s Spec) MarshalText() ([]byte, error) {
	if s.text == "" {
		return nil, parseError("expression", 0, "uninitialized Spec")
	}
	return []byte(s.text), nil
}

// UnmarshalText replaces s with a parsed expression on success.
func (s *Spec) UnmarshalText(text []byte) error {
	parsed, err := Parse(string(text))
	if err == nil {
		*s = *parsed
	}
	return err
}

// Next returns the first scheduled instant strictly after after, in its
// location. It searches up to eight calendar years, the longest gap between
// leap days, so a February 29 schedule is never exhausted early. Missing wall times coalesce
// at the forward clock change, and repeated wall times run on the first pass.
func (s *Spec) Next(after time.Time) time.Time {
	if s.fields[month].values == 0 {
		return time.Time{}
	}
	wall := wallClock(after)
	limit := wall.AddDate(8, 0, 0)
	for wall = wall.Add(time.Second); !wall.After(limit); {
		y, m, d := wall.Date()
		h, min, sec := wall.Clock()
		switch {
		case !s.fields[month].has(int(m)):
			wall = time.Date(y, m+1, 1, 0, 0, 0, 0, time.UTC)
		case !s.dayMatches(d, wall.Weekday()):
			wall = time.Date(y, m, d+1, 0, 0, 0, 0, time.UTC)
		case !s.fields[hour].has(h):
			wall = time.Date(y, m, d, h+1, 0, 0, 0, time.UTC)
		case !s.fields[minute].has(min):
			wall = time.Date(y, m, d, h, min+1, 0, 0, time.UTC)
		case !s.fields[second].has(sec):
			wall = wall.Add(time.Second)
		default:
			candidate := resolveWall(wall, after.Location())
			if candidate.After(after) {
				return candidate
			}
			// after lies in the second pass of a fold. All wall times
			// until the old period's end have already run.
			start, _ := after.ZoneBounds()
			wall = wallClock(start.Add(-time.Second)).Add(time.Second)
		}
	}
	return time.Time{}
}

func (s *Spec) dayMatches(day int, weekday time.Weekday) bool {
	dom, dow := s.fields[monthDay], s.fields[weekDay]
	if dom.star || dow.star {
		return dom.has(day) && dow.has(int(weekday))
	}
	return dom.has(day) || dow.has(int(weekday))
}

// wallClock encodes local calendar fields in UTC, where calendar arithmetic has
// neither gaps nor folds. Cron expressions operate at whole-second precision.
func wallClock(t time.Time) time.Time {
	y, m, d := t.Date()
	h, min, sec := t.Clock()
	return time.Date(y, m, d, h, min, sec, 0, time.UTC)
}

func resolveWall(wall time.Time, loc *time.Location) time.Time {
	y, m, d := wall.Date()
	h, min, sec := wall.Clock()
	t := time.Date(y, m, d, h, min, sec, 0, loc)
	actual := wallClock(t)
	start, end := t.ZoneBounds()
	// Date can normalize a missing time in either direction. The adjacent
	// period boundary is the instant the clock first goes past the gap.
	if actual.Before(wall) {
		return end
	}
	if actual.After(wall) {
		return start
	}
	if !start.IsZero() {
		// Date may have selected the later occurrence of a repeated time.
		// Reinterpret its wall fields using the previous period's offset.
		_, offset := t.Zone()
		_, prevOffset := start.Add(-time.Second).Zone()
		earlier := t.Add(time.Duration(offset-prevOffset) * time.Second)
		if earlier.Before(start) && prevOffset > offset {
			return earlier
		}
	}
	return t
}
