<img align="right" src="https://images.luminyra.dev/luminyra/github/tick/logo-v5.webp" alt="A mechanical timer with coral arrows on its dial." width="96" height="96">

# tick

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/tick.svg)](https://pkg.go.dev/github.com/luminyra/tick)
[![CI](https://github.com/luminyra/tick/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/tick/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/luminyra/tick)](https://goreportcard.com/report/github.com/luminyra/tick)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

tick runs scheduled jobs inside a Go service. Run a function at a fixed interval, at a calendar time, or once at a specific instant. Each job receives a context, returns an error, and chooses what happens if the next run comes due while it is busy.

- **Calendar schedules.** Five- or six-field cron, daily and weekly times, per-job time zones and explicit daylight saving behavior.
- **Bounded work.** Skip or queue an overlapping run, allow concurrent runs, or cap concurrency across all jobs. Missed ticks coalesce when a process wakes late.
- **Service lifecycle.** Use the scheduler on its own or register it with `srv.Serve`. Graceful shutdown drains active jobs. Forced shutdown cancels their contexts.
- **Run history.** Observe each outcome, log with its job and scheduled time, and coordinate replicas with a shared `Claimer`.

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/tick/cover-v4.webp" alt="A stopwatch with a red hand and a looping cord." width="640">
</p>

## Contents

- [When to use it](#when-to-use-it) · [Install](#install) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [How it works](#how-it-works) · [API at a glance](#api-at-a-glance) · [Development](#development)

## When to use it

Use tick for recurring in-process work such as refreshing the product catalog, scanning inventory, or publishing a daily order report. Schedules live in memory. If work must survive a process restart and replay missed runs, use a persistent job queue.

## Install

```sh
go get github.com/luminyra/tick
```

Requires Go 1.27 or later. The core imports the standard library and four Luminyra modules, `conc`, `errs`, `fp` and `resil`. `LogAttrs` has the signature of `obs.AttrFunc`, so it works with `obs` without tick importing it.

## Getting started

This service refreshes an inventory every minute and drains on Ctrl-C.

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/luminyra/tick"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var sched tick.Scheduler
	sched.Add(tick.Job{
		Name:     "inventory",
		Schedule: tick.Every(time.Minute),
		Timeout:  10 * time.Second,
		Run: func(ctx context.Context) error {
			log.Print("refreshing inventory")
			// Pass ctx to the database or API call here.
			return nil
		},
	})
	if err := sched.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
```

Register all jobs before starting the scheduler. The zero value uses the local time zone and skips overlapping runs.

## Common tasks

### Schedule calendar work

```go
weekdays := tick.MustParse("0 9 * * MON-FRI")
sydney, err := time.LoadLocation("Australia/Sydney")
if err != nil {
	return err
}
report := tick.In(sydney, weekdays)
next := report.Next(time.Now())
```

Use `Parse` for user input. Its errors include the field name and zero-based byte position. `Spec` also supports text marshaling and unmarshaling for configuration files.

| Rule | Meaning |
| --- | --- |
| `tick.Every(15 * time.Minute)` | Every 15 minutes on a fixed UTC grid (:00, :15, :30, :45), starting at the next grid point after startup |
| `tick.Daily(8, 30)` | Every day at 08:30 |
| `tick.Weekly(time.Monday, 9, 0)` | Mondays at 09:00 |
| `tick.Once(at)` | The instant `at`, if it is still ahead |
| `tick.MustParse("*/10 * * * * *")` | Every tenth second |
| `tick.MustParse("0 9 1 * MON")` | At 09:00 on the first of the month and on every Monday |

Cron fields are minute, hour, day of month, month and weekday, optionally preceded by seconds. Each field supports `*`, lists, ranges and steps. Months and weekdays accept English abbreviations. Sunday is 0 or 7. Presets are `@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight` and `@hourly`. For a fixed duration use `Every`. Its runs fall on multiples of the interval counted from Go's zero time, so `Every(24 * time.Hour)` runs at midnight UTC. Use a cron expression to align with local wall-clock times. The extensions `L`, `W` and `#` are unsupported.

### Choose how to handle slow jobs

| Overlap | While the previous run is active |
| --- | --- |
| `tick.Skip` (default) | Skip this occurrence and report `Overlapped` |
| `tick.Queue` | Keep one pending occurrence and start it when the previous run finishes. With a `Claimer`, the pending occurrence claims when it fires. Further occurrences report `Overlapped` while the slot is occupied |
| `tick.Concurrent` | Admit another run |

The overlap policy applies within one scheduler. With a `Claimer`, replicas arbitrate each occurrence, not the job as a whole: while one replica is still running an occurrence, another replica can claim and start the next one. To extend `Skip` across replicas, use a `Claimer` that also implements `tick.Holder` and give the job a `Timeout`; see [Coordinate replicas](#coordinate-replicas).

Set `Scheduler.MaxConcurrent` to share execution slots across jobs. Each job can have one run waiting for a slot. Firings missed during that wait coalesce, including with `Concurrent`, and each firing merged into the waiting run reports `Overlapped`. For example, if a one-second job waits from second 2 to second 6.5, it runs once when admitted and is next due at second 7. While slots are available, a slow claim follows the job's chosen overlap policy.

`Job.Timeout` starts when the job begins running. Jobs should return when their context ends so shutdown and timeouts can finish. A job hitting its own timeout reports `TimedOut`, and the error matches `resil.ErrTimeout`. A forced stop reports `Canceled`.

<p align="center">
  <a href="https://images.luminyra.dev/luminyra/github/tick/demo-v4.webp"><img src="https://images.luminyra.dev/luminyra/github/tick/demo-v4.webp" alt="An export starts at 20 ms. At 40 ms the next run reports Overlapped. The first run then succeeds." width="760"></a>
</p>

### Coordinate replicas

Set `Scheduler.Claimer` to an implementation shared by the replicas. It must atomically claim the key until at least the supplied expiry. The key is the job name, an `@`, and the scheduled instant in UTC RFC 3339 format, including fractional seconds when present. For example, two replicas running `settle-payments` at midnight on December 7 both claim `settle-payments@2026-12-07T00:00:00Z`.

Each occurrence has a fixed claim deadline, the immediate successor of its scheduled time or 24 hours after its final firing. A late replica uses the same deadline as an on-time replica. A queued occurrence claims when it fires, so it holds its claim however long the previous run takes. The store must check its own clock in the same atomic operation that records the claim and reject requests at or past that deadline. Retain successful claims until at least the deadline, even if the job finishes sooner.

A claim covers one occurrence. It does not stop another replica from running the next occurrence while this one is still running. For that, the `Claimer` can also implement `tick.Holder`:

```go
Hold(ctx context.Context, job string, expires time.Time) (release func(context.Context) error, ok bool, err error)
```

A `Skip` job with a positive `Timeout` then holds a lease on its name for each run. After winning the claim and a concurrency slot, the replica calls `Hold` with `expires` set to its local time plus the job's `Timeout`, and reports `Overlapped` without running if another replica's lease is still in force. Acquiring the lease consumes part of that timeout. A late grant is released without starting the job. The run context expires no later than the lease. tick calls `release` when the run ends, whether it succeeds, fails, panics or times out, and only logs a failed release. A replica that crashes holds the lease until it expires, so another replica resumes at the first occurrence after that. This assumes that replica clocks agree to well within the `Timeout` and that jobs return when their context ends. A `Skip` job without a `Timeout` holds no lease, and `Start` logs a warning for it. `tick.MemoryClaimer` implements both interfaces in memory for tests and for schedulers in one process.

An expired window or a storage error reports `Failed` and skips the job. A losing replica reports `ClaimedElsewhere`. If shutdown interrupts a claim and the store returns the cancellation error, the outcome is `Canceled`.

Deduplication requires every replica to compute the same scheduled instants. `Every`, the calendar schedules and the same `Once` instant do so, given the same location for calendar schedules. A custom `Schedule` must derive its instants from absolute time, not from the scheduler's start. See the [two-replica example](example_test.go).

### Observe outcomes and enrich logs

```go
logger := slog.New(obs.NewHandler(slog.NewJSONHandler(os.Stdout, nil), tick.LogAttrs))
// In Job.Run, use the context supplied by tick.
logger.InfoContext(ctx, "order report published")
```

Inside a job, records carry `job`, `scheduled` and `run` attributes. Set `Scheduler.Observe` to collect events with scheduled and actual start times, duration, outcome and error. Use `Event.Job` and `Event.Scheduled` as the authoritative identity. Structured run errors include a `tick` log group with both fields. The flat keys follow the usual `errs` precedence and can contain the underlying operation’s attributes. Observers run synchronously and may be called concurrently, so keep them quick and protect shared state. Without an observer, failures and timeouts go to `Scheduler.Logger` or `slog.Default()`. A panic in `Observe` is recovered and logged there too.

## How it works

Each job owns one scheduling goroutine and timer. The next deadline is computed from the previous scheduled instant to avoid drift. A timer waits at most a minute before checking the wall clock again, so a clock change or a suspended machine delays a firing by at most that much. After a late wake-up, tick admits one occurrence and advances to a future deadline. An admitted occurrence claims its key, acquires a concurrency slot and runs with its timeout. A panic retains the original stack in a `conc.Panic`; the event's error has a one-line message and carries that stack as its `stack` log attribute. A job that calls `runtime.Goexit` reports `conc.ErrGoexit`. Another job can continue after either failure. A panic in a `Schedule`, or a `Schedule` that returns an instant not strictly after its argument, is logged and stops only that job.

Calendar schedules search up to eight years for a matching wall-clock time, enough for every February 29. `Next` returns an instant strictly after its argument, or the zero time when the schedule is exhausted. In a spring-forward gap, missed matches run once at the clock change. For example, a New York 02:30 job runs at 03:00 that morning. In a fall-back fold only the first occurrence runs. Fixed intervals measure elapsed time across both changes.

`Start(ctx)` uses the context for startup. `Shutdown(ctx)` stops new triggers and drains runs that have started. Queued occurrences and runs still waiting for a concurrency slot report `Canceled` without running. When the shutdown context ends it cancels outstanding work and returns an error. `Close()` cancels immediately and waits for jobs to return. `Wait()` stays blocked after the last `Once` until shutdown completes. `Run(ctx)` drains gracefully when its context ends, for at most `Scheduler.ShutdownTimeout` if set. Set a job timeout, `ShutdownTimeout`, or call `Shutdown` with a deadline if a job may wait indefinitely for cancellation. An application using `srv` can register `srv.Serve("jobs", &sched)`. See the [service lifecycle example](examples/withsrv/main.go).

## API at a glance

| Task | API |
| --- | --- |
| Define a schedule | `Schedule.Next`, `Every`, `Daily`, `Weekly`, `Once`, `In` |
| Load cron expressions | `Parse`, `MustParse`, `Spec.MarshalText`, `Spec.UnmarshalText` |
| Register work | `Scheduler.Add`, `Job`, `Overlap` |
| Run standalone | `Scheduler.Run` |
| Manage lifecycle | `Scheduler.Start`, `Wait`, `Shutdown`, `Close` |
| Deduplicate a scheduled occurrence | `Claimer.Claim`, `MemoryClaimer` |
| Keep a job's runs from overlapping across replicas | `Holder.Hold` |
| Collect outcomes | `Scheduler.Observe`, `Event`, `Outcome` |
| Add run attributes to slog | `LogAttrs` with `obs.NewHandler` |

## Development

`make check` checks formatting and module metadata, builds and vets all modules, runs shuffled race tests, enforces 95% library statement coverage, fuzzes `Parse` and runs the examples. The scheduler tests use `testing/synctest`. To fuzz for longer, run `make fuzz FUZZTIME=1m`.

Cron tests compare `Next` with sequences recorded from robfig/cron v3.0.1 in [testdata/cron_reference.tsv](testdata/cron_reference.tsv). Separate cases cover tick's behavior when daylight saving transitions skip or repeat a local time. The root module and its tests depend only on the Go standard library and Luminyra packages.

Run `make examples` to check the [inventory scans, order report overlap, and replica claims](example_test.go) and run the [service lifecycle example](examples/withsrv/main.go). Use `make bench` to measure `Next` on frequent, sparse and impossible expressions.

## Versioning

tick follows [semantic versioning](https://semver.org/). Minor releases before v1.0 may change the API. Changes are listed in the [changelog](CHANGELOG.md).

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md) and [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md).

tick is released under the [MIT License](LICENSE).
