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
- **Durable schedules.** Opt in to a `Store` to keep schedules that users create at run time, record each occurrence, and catch up the runs missed during a restart, once per occurrence across replicas.

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/tick/cover-v4.webp" alt="A stopwatch with a red hand and a looping cord." width="640">
</p>

## Contents

- [When to use it](#when-to-use-it) · [Install](#install) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [Keep schedules across restarts](#keep-schedules-across-restarts) · [How it works](#how-it-works) · [API at a glance](#api-at-a-glance) · [Development](#development)

## When to use it

Use tick for recurring in-process work such as refreshing the product catalog, scanning inventory, or publishing a daily order report. Schedules live in memory by default. Set a `Store` when schedules must survive a restart: reminders, routines and follow-ups that users create at run time, or a daily job whose missed runs should be made up after an outage.

tick fires each occurrence at most once and does not retry a failed run. If every piece of work must eventually succeed, have the job enqueue it in a persistent queue such as `dove/outbox`.

## Install

```sh
go get github.com/luminyra/tick
```

Requires Go 1.27 or later. The core imports the standard library and four Luminyra modules, `conc`, `errs`, `fp` and `resil`. `LogAttrs` has the signature of `obs.AttrFunc`, so it works with `obs` without tick importing it.

The PostgreSQL store is a separate module, so the core stays free of database code:

```sh
go get github.com/luminyra/tick/postgres
```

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

## Keep schedules across restarts

Durability is opt-in. Without a `Store`, nothing below applies and the scheduler behaves as described above.

### Store schedules in PostgreSQL

`tick/postgres` implements `tick.Store` on a `cask.DB`. Create its two tables with the statements from `Schema`, for example in a cask migration, and give every replica the same store:

```go
db, err := cask.Open("pgx", cfg.Database, cask.Config{Dialect: cask.Postgres})
if err != nil {
	return err
}
store, err := postgres.New(db, postgres.Config{}) // Tables tick_schedules and tick_runs.
if err != nil {
	return err
}
sched := tick.Scheduler{Store: store, Claimer: box.Claimer()}
```

The tables are `<Table>_schedules`, one row per entry, and `<Table>_runs`, one row per durable job. Instants are stored as nanoseconds since the Unix epoch. Store operations join the cask transaction in their context, so `sched.Save(ctx, entry)` inside `db.Tx` commits the entry with the row it belongs to. `cask.SQLite` also works, which suits tests. `tick.MemoryStore` implements the same interface in memory, for tests and single processes that need runtime schedules but not durability.

The `Claimer` is optional. Durable occurrences are arbitrated by the store itself, as described below. `dove/outbox`'s `box.Claimer()` still deduplicates the scheduler's other jobs, and its `Holder` keeps durable `Skip` jobs with a `Timeout` from overlapping across replicas.

### Make a code-defined job durable

```go
sched.Add(tick.Job{
	Name:     "daily-report",
	Schedule: tick.MustParse("0 7 * * *"),
	Durable:  true,
	CatchUp:  tick.CatchUp{Missed: tick.FireOnce, Within: 12 * time.Hour},
	Run: func(ctx context.Context) error {
		day, _ := tick.Scheduled(ctx) // The occurrence this run is for.
		return publishReport(ctx, day)
	},
})
```

A durable job records the latest occurrence it handled under its name. Its first start records the start time, so it replays nothing. Each later start, and each late wake-up of a running scheduler, handles the occurrences since the recorded one with the job's `CatchUp` policy. `tick.Scheduled` gives a run its occurrence's scheduled instant. Jobs without `Durable` keep their in-memory behavior even when the scheduler has a store. `Start` returns an error for a durable job or a handler without a store.

### Let users create schedules

Register a `Handler` for each kind of stored schedule, then create entries at run time:

```go
sched.Handle("reminder", tick.Handler{
	Timeout: 30 * time.Second,
	Run: func(ctx context.Context, f tick.Firing) error {
		return notify(ctx, f.Entry.Namespace, f.Entry.Payload, f.Scheduled, f.Missed)
	},
})

entry, err := sched.Save(ctx, tick.Entry{
	ID:        "routine-42",
	Namespace: "user-7",
	Handler:   "reminder",
	Spec:      "0 9 * * MON-FRI; 30 16 * * MON-FRI",
	Location:  "Asia/Singapore",
	Payload:   payload,
	CatchUp:   tick.CatchUp{Missed: tick.FireOnce, Within: 6 * time.Hour},
})
// entry.NextRun is the first occurrence, Monday to Friday at 09:00 or 16:30 Singapore time.
```

| Field | Meaning |
| --- | --- |
| `ID` | Unique key. Saving the same ID again replaces the entry |
| `Namespace` | The owner, for `Store.Entries`. tick does not interpret it |
| `Handler` | The registered handler that runs the entry |
| `Spec` | The schedule, in the format below |
| `Location` | IANA time zone for calendar specs. Empty means UTC |
| `Payload` | Bytes passed to the handler in `Firing.Entry.Payload` |
| `Paused` | A paused entry stays stored but does not fire |
| `CatchUp` | The policy for occurrences missed while no scheduler ran |
| `LastFired`, `NextRun` | Run marks kept by the scheduler. `Save` ignores the values passed in |

`Save` validates the entry and returns an error matching `tick.ErrInvalid` for a missing ID or handler, a bad spec or zone, an invalid policy, or a schedule with no occurrence after now. A new entry first fires at its first occurrence after now, not when it is saved. Changing `Spec` or `Location` reschedules it from now. `Pause(ctx, id, true)` pauses an entry and `Pause(ctx, id, false)` resumes it from now, skipping the occurrences it missed while paused. Changing only the payload or the policy keeps its run marks. `Remove` deletes the entry, and reports `tick.ErrNotFound` if there is none. Read entries from the store with `Store.Entry` and `Store.Entries`.

A running scheduler handles a change made through its own `Save`, `Pause` or `Remove` at once. Other replicas see it within `Scheduler.PollInterval`, 10 seconds by default. Pausing, removing or rescheduling takes effect on every replica at once, because the replica that fires an occurrence first checks that the entry still matches what it read. A run that has already started finishes. When a one-shot entry has fired, it stays stored with a zero `NextRun` until it is removed.

`ParseSchedule` reads the `Spec` format:

| Spec | Meaning |
| --- | --- |
| `30 16 * * MON-FRI` | Any cron expression or preset accepted by `Parse`, in `Location` |
| `@every 15m` | `Every(15 * time.Minute)`, on the same UTC grid; at least a second |
| `@once 2026-12-24T09:00:00+08:00` | `Once` at an RFC 3339 instant, before the year 2262 |
| `0 9 * * *; 30 16 * * *` | The union of the parts. An instant two parts share runs once |

A spec that a user wrote can be passed on as it is: it has at most 4096 bytes and 64 parts, and none runs more often than once a second. Whether that is too often for your application is for you to check before `Save`.

Each handler has its own `Overlap` and `Timeout`, applied to each entry separately: with `Skip`, the next occurrence of an entry reports `Overlapped` while that entry's previous run is still active. Events of entries carry the handler name in `Event.Job` and the entry's ID in `Event.Entry`, and their run contexts add an `entry` log attribute. Leases and claim keys name an entry `<handler>/<id>`.

### Catch up missed occurrences

An occurrence counts as missed when the scheduler handles it more than a minute after its scheduled time, typically because no scheduler was running. `CatchUp` decides what happens to missed occurrences. An occurrence handled on time always runs.

| `CatchUp` | After an outage that missed 02:00, 03:00 and 04:00, handled at 04:30 |
| --- | --- |
| `{}` or `{Missed: tick.SkipMissed}` | Nothing runs. The next run is at 05:00 |
| `{Missed: tick.FireOnce}` | 04:00 runs once, standing for all three |
| `{Missed: tick.FireEach}` | 02:00, 03:00 and 04:00 run one after another |
| `{Missed: tick.FireEach, Limit: 2}` | 03:00 and 04:00 run. `Limit` keeps the latest; zero means 10, at most 1000 |
| `{Missed: tick.FireEach, Within: 90 * time.Minute}` | 03:00 and 04:00 run. Older occurrences are dropped |

If an occurrence is also due on time, `FireOnce` runs only that one. Caught-up runs of an entry have `Firing.Missed` set. Runs replayed by `FireEach` execute in order in one worker, which counts as one active run for the overlap policy. tick finds the latest missed occurrences without enumerating the whole outage, so a frequent schedule that was down for months catches up as quickly as an hourly one. Calendar specs follow the same daylight saving rules as above: a New York `30 2 * * *` entry caught up across the March change runs at 02:30 EST, 03:00 EDT on the day of the change, then 02:30 EDT.

### Guarantees and limits

- **Once per occurrence across replicas.** Before running an occurrence, a replica records it in the store with a compare-and-set: `Store.Advance` moves an entry's run marks only if the entry is not paused and its spec, location and run marks still hold the values the replica read, and `Store.RecordFired` moves a durable job's last occurrence only forward. The replica that wins runs the occurrence; the others report `ClaimedElsewhere`. A catch-up records its latest occurrence once for all the runs it selects.
- **At most once.** The record comes first, so a process that crashes after recording an occurrence and before finishing it does not run it again after the restart. A failed, timed-out or panicking run reports its outcome like any other job and is not retried.
- **Store failures.** An occurrence that cannot be recorded does not run and stays due. The scheduler tries again every `PollInterval`, and a durable job also at its next occurrence, until the store answers. It then runs what the `CatchUp` policy selects: an occurrence less than a minute late runs as usual, and older ones count as missed, so set `Missed` for a job that must run after a longer outage of the store. The same goes for a durable job that cannot read its last occurrence at startup. A durable job reports each occurrence that it could not record as `Failed` once, however many tries follow, and an entry at every try; if a later try succeeds, the run reports its own outcome. Each store call times out after 30 seconds, so a database that stops answering delays the scheduler instead of stopping it. If the store kept a record although the call failed, the next try finds the occurrence taken and reports `ClaimedElsewhere`: it does not run, rather than twice.
- **Clocks.** Due times and the one-minute threshold use each replica's clock. Replicas need roughly synchronized clocks, as with `Claimer`.
- **Schedules.** A durable job's schedule must produce the same instants after a restart, as `Every` and the calendar schedules do. A stored entry whose spec, zone or catch-up policy another writer made invalid is logged and stopped by clearing its `NextRun`.

## How it works

Each job owns one scheduling goroutine and timer. The next deadline is computed from the previous scheduled instant to avoid drift. A timer waits at most a minute before checking the wall clock again, so a clock change or a suspended machine delays a firing by at most that much. After a late wake-up, tick admits one occurrence and advances to a future deadline. An admitted occurrence claims its key, acquires a concurrency slot and runs with its timeout. A panic retains the original stack in a `conc.Panic`; the event's error has a one-line message and carries that stack as its `stack` log attribute. A job that calls `runtime.Goexit` reports `conc.ErrGoexit`. Another job can continue after either failure. A panic in a `Schedule`, or a `Schedule` that returns an instant not strictly after its argument, is logged and stops only that job.

Calendar schedules search up to eight years for a matching wall-clock time, enough for every February 29. `Next` returns an instant strictly after its argument, or the zero time when the schedule is exhausted. In a spring-forward gap, missed matches run once at the clock change. For example, a New York 02:30 job runs at 03:00 that morning. In a fall-back fold only the first occurrence runs. Fixed intervals measure elapsed time across both changes.

`Start(ctx)` uses the context for startup. `Shutdown(ctx)` stops new triggers and drains runs that have started. Queued occurrences and runs still waiting for a concurrency slot report `Canceled` without running. When the shutdown context ends it cancels outstanding work and returns an error. `Close()` cancels immediately and waits for jobs to return. `Wait()` stays blocked after the last `Once` until shutdown completes. `Run(ctx)` drains gracefully when its context ends, for at most `Scheduler.ShutdownTimeout` if set. Set a job timeout, `ShutdownTimeout`, or call `Shutdown` with a deadline if a job may wait indefinitely for cancellation. An application using `srv` can register `srv.Serve("jobs", &sched)`. See the [service lifecycle example](examples/withsrv/main.go).

With handlers, `Start` also starts a poller. Each round reads up to 100 entries due before the next round from the store, ordered by `NextRun`, handles those already due, and sleeps until the earliest of the rest, `PollInterval`, or a local change. A full batch of due entries starts the next round at once. Entries whose handler is not registered on this replica are left for others. Each due entry runs through the same machinery as a job: claim, concurrency slot, lease, timeout and event.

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
| Keep schedules and run marks | `Scheduler.Store`, `Store`, `MemoryStore`, `postgres.New` |
| Catch up a code-defined job after a restart | `Job.Durable`, `Job.CatchUp`, `CatchUp`, `Missed`, `Scheduled` |
| Run schedules created at run time | `Scheduler.Handle`, `Handler`, `Firing`, `Scheduler.Save`, `Pause`, `Remove`, `Entry` |
| Parse a stored schedule | `ParseSchedule` |

## Development

`make check` checks formatting and module metadata, builds and vets all modules, runs shuffled race tests, enforces 95% statement coverage of the library and of the PostgreSQL store, fuzzes `Parse` and runs the examples. The store's unit tests run its contract on SQLite. `make integration` runs the contract and the scheduling scenarios, catch-up after a restart, two replicas on one database, runtime changes and daylight saving time, against a disposable PostgreSQL 18.7 container. The scheduler tests use `testing/synctest`. To fuzz for longer, run `make fuzz FUZZTIME=1m`.

Cron tests compare `Next` with sequences recorded from robfig/cron v3.0.1 in [testdata/cron_reference.tsv](testdata/cron_reference.tsv). Separate cases cover tick's behavior when daylight saving transitions skip or repeat a local time. The root module and its tests depend only on the Go standard library and Luminyra packages. The `postgres` module adds cask, and pgx and SQLite drivers for its tests.

Run `make examples` to check the [inventory scans, order report overlap, and replica claims](example_test.go) and run the [service lifecycle example](examples/withsrv/main.go). Use `make bench` to measure `Next` on frequent, sparse and impossible expressions.

## Versioning

tick follows [semantic versioning](https://semver.org/). Minor releases before v1.0 may change the API. Changes are listed in the [changelog](CHANGELOG.md).

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md) and [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md).

tick is released under the [MIT License](LICENSE).
