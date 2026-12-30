package tick

import (
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/luminyra/errs"
)

// Schedule returns the next instant strictly after its argument. A zero time
// means the schedule is exhausted. Implementations may be shared between jobs.
type Schedule interface {
	Next(after time.Time) time.Time
}

// A typed nil Schedule can be stored in a non-nil interface. Validate it at
// registration instead of calling its method from a job's timer goroutine.
func nilSchedule(s Schedule) bool {
	if s == nil {
		return true
	}
	v := reflect.ValueOf(s)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	}
	return false
}

// A zero Spec, such as a configuration field that was never set, never
// fires. Reject it at registration instead of letting the job sit idle.
func uninitializedSpec(s Schedule) bool {
	spec, ok := s.(*Spec)
	return ok && spec.text == ""
}

type scheduleFunc func(time.Time) time.Time

func (f scheduleFunc) Next(after time.Time) time.Time { return f(after) }

// Every schedules runs a fixed duration apart. The interval must be positive.
//
// Runs fall on multiples of d counted from the zero time, as computed by
// [time.Time.Truncate], so replicas started at different moments produce the
// same instants and a [Claimer] can deduplicate them. The first run is at the
// next multiple after startup, not one full interval later. The grid ignores
// time zones: Every(24*time.Hour) runs at midnight UTC. Use a cron expression
// to align runs with local wall-clock times.
func Every(d time.Duration) Schedule {
	if d <= 0 {
		panic("tick: interval must be positive")
	}
	return scheduleFunc(func(after time.Time) time.Time { return after.Truncate(d).Add(d) })
}

// Daily schedules a job at the given local hour and minute every day.
func Daily(hour, minute int) Schedule {
	return calendarSchedule(-1, hour, minute)
}

// Weekly schedules a job at the given weekday, hour and minute in local time.
func Weekly(day time.Weekday, hour, minute int) Schedule {
	if day < time.Sunday || day > time.Saturday {
		panic("tick: weekday out of range")
	}
	return calendarSchedule(day, hour, minute)
}

func calendarSchedule(day time.Weekday, h, m int) *Spec {
	if h < 0 || h > 23 || m < 0 || m > 59 {
		panic("tick: hour or minute out of range")
	}
	s := &Spec{}
	s.fields[second].values = 1
	s.fields[minute].values = 1 << m
	s.fields[hour].values = 1 << h
	s.fields[monthDay] = fieldSet{values: 1<<32 - 2, star: true}
	s.fields[month].values = 1<<13 - 2
	if day < 0 {
		s.fields[weekDay] = fieldSet{values: 1<<7 - 1, star: true}
		s.text = fmt.Sprintf("%d %d * * *", m, h)
	} else {
		s.fields[weekDay].values = 1 << day
		s.text = fmt.Sprintf("%d %d * * %d", m, h, day)
	}
	return s
}

// Once schedules a single run at the given instant. It then returns zero.
func Once(at time.Time) Schedule {
	return scheduleFunc(func(after time.Time) time.Time {
		if at.After(after) {
			return at
		}
		return time.Time{}
	})
}

// In evaluates schedule using loc as the local time zone.
func In(loc *time.Location, schedule Schedule) Schedule {
	if loc == nil || nilSchedule(schedule) {
		panic("tick: In requires a location and schedule")
	}
	return scheduleFunc(func(after time.Time) time.Time {
		return schedule.Next(after.In(loc))
	})
}

const (
	// minEvery is as fine as a cron expression gets.
	minEvery     = time.Second
	maxSpecBytes = 4096
	maxSpecParts = 64
)

// ParseSchedule parses the text form of a schedule that a [Store] keeps in
// Entry.Spec:
//
//   - a cron expression or preset accepted by [Parse], such as "30 16 * * MON-FRI";
//   - "@every " and a duration of at least a second accepted by
//     [time.ParseDuration], such as "@every 15m", for [Every];
//   - "@once " and an RFC 3339 instant, such as
//     "@once 2026-12-24T09:00:00+08:00", for [Once];
//   - several of these separated by semicolons, such as
//     "0 9 * * *; 30 16 * * *", for their union. An instant that more than one
//     of them produces runs once.
//
// The text may come from a user, so it is at most 4096 bytes long and has at
// most 64 parts.
//
// Calendar parts use the location of the time passed to Next; wrap the
// result in [In] to choose one.
func ParseSchedule(text string) (Schedule, error) {
	if len(text) > maxSpecBytes || strings.Count(text, ";") >= maxSpecParts {
		return nil, errs.New(fmt.Sprintf("tick: a schedule has at most %d bytes and %d parts", maxSpecBytes, maxSpecParts))
	}
	var parts []Schedule
	for part := range strings.SplitSeq(text, ";") {
		rule, err := parseRule(strings.TrimSpace(part))
		if err != nil {
			return nil, err
		}
		parts = append(parts, rule)
	}
	if len(parts) == 1 {
		return parts[0], nil
	}
	return union(parts), nil
}

func parseRule(text string) (Schedule, error) {
	if arg, ok := strings.CutPrefix(text, "@every"); ok && (arg == "" || arg[0] == ' ') {
		d, err := time.ParseDuration(strings.TrimSpace(arg))
		if err != nil || d < minEvery {
			return nil, errs.New(fmt.Sprintf("tick: %q: expected a duration of at least %v", text, minEvery))
		}
		return Every(d), nil
	}
	if arg, ok := strings.CutPrefix(text, "@once"); ok && (arg == "" || arg[0] == ' ') {
		at, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(arg))
		if err != nil {
			return nil, errs.New(fmt.Sprintf("tick: %q: expected an RFC 3339 instant", text))
		}
		return Once(at), nil
	}
	if text == "" {
		return nil, errs.New("tick: empty schedule")
	}
	return Parse(text)
}

// union runs at every instant of each of its schedules.
type union []Schedule

func (u union) Next(after time.Time) time.Time {
	var next time.Time
	for _, rule := range u {
		if at := rule.Next(after); !at.IsZero() && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	return next
}
