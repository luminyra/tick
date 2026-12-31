# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.3] - 2027-01-01

Released as `v0.4.3`.

### Security

- `Scheduler.Save` refuses an entry whose next run is after the year 2262, and `ParseSchedule` such an `@once`. The SQL store keeps instants as nanoseconds, so a later one wrapped into the past and stayed due: the entry ran in every round, and enough of them kept all others from running. A stored entry with a wrapped next run is stopped and logged, and a schedule ends with its last run before that year.
- Catching up an entry whose spec has many parts looks for the next instant of each part only once the last one has passed. An entry with parts that rarely or never run held up the others, and a shutdown, for seconds after a long outage.

## [0.4.2] - 2026-12-31

Released as `v0.4.2`.

### Security

- `ParseSchedule`, and with it `Scheduler.Save`, refuses an `@every` below one second, a spec longer than 4096 bytes and one of more than 64 parts. A stored entry with such a spec is stopped and logged. The catch-up of a schedule that runs in dense bursts goes through a bounded number of instants, so that no single entry can hold up the others or a shutdown.

## [0.4.1, postgres 0.1.3] - 2026-12-29

Released as `v0.4.1`, `postgres/v0.1.3`.

### Dependencies

- [`tick`](https://github.com/luminyra/tick/compare/v0.4.0...v0.4.1) updates its Go module dependencies, including `conc v0.6.0`, `resil v0.8.1`.
- [`postgres`](https://github.com/luminyra/tick/compare/postgres/v0.1.2...postgres/v0.1.3) updates its Go module dependencies, including `cask v0.8.1`.

## [postgres 0.1.2] - 2026-12-23

Released as `postgres/v0.1.2`.

### Changed

- postgres: `New` checks `Config.Table` with `cask.SplitName`, which refuses the names it refused before, and also a prefix of more than 43 bytes after the schema: PostgreSQL would cut the names of its indexes, so that two of them could become the same.
- postgres requires cask v0.8.0 and tick v0.4.0.

## [0.4.0] - 2026-12-23

Released as `v0.4.0`.

### Fixed

- A durable job whose occurrence could not be recorded, because its `Store` failed at that moment, no longer loses the occurrence. It tries again every `PollInterval`, 10 seconds by default, and at its next occurrence, until the store answers, and then runs what its `CatchUp` policy selects, as stored entries already did. Before, a daily job missed the day when the database was away for the seconds around its time. The occurrence reports `Failed` once and then the outcome of its run. A job with `SkipMissed`, the default, still skips an occurrence more than a minute late.
- A durable job that could not read its last occurrence at startup, or record its baseline, tries again and catches up. Before, it went on without catching up.
- The store calls of durable jobs time out after 30 seconds, as those of the poll loop do.

## [0.3.1] - 2026-12-20

Released as `v0.3.1`.

### Fixed

- A stored entry with an invalid catch-up policy, written by another writer than `Save`, no longer panics the poll loop and crashes the process. It is logged and stopped like an entry with an invalid spec.
- A `Concurrent` handler's entry no longer loses its overlap bookkeeping when one of several active runs finishes: the scheduler counts active runs instead of flagging one.
- Each store call of the poll loop times out after 30 seconds, so a stuck database delays polling instead of blocking it forever.
- postgres: the contract tests no longer depend on sleep-based baselines that failed on a slow database.

## [postgres 0.1.1] - 2026-12-19

Released as `postgres/v0.1.1`.

### Changed

- postgres requires cask v0.6.0.

## [0.3.0] - 2026-12-15

Released as `v0.3.0`, with the new `postgres/v0.1.0`.

### Added

- Durable schedules, opt-in through the new `Scheduler.Store` field. Without a store nothing changes.
- `Store`, the storage interface for schedule entries created at run time and for the run bookkeeping of durable jobs. Its `Advance` and `RecordFired` operations are compare-and-sets, so replicas sharing a store fire each occurrence once; the losers report `ClaimedElsewhere`.
- `MemoryStore`, an in-memory `Store` for tests and single processes.
- The `github.com/luminyra/tick/postgres` module, a `Store` on PostgreSQL through cask, with `Schema` for its two tables. Operations join the cask transaction in their context. It also runs on cask's SQLite dialect.
- `Job.Durable` and `Job.CatchUp`: a durable job records each occurrence in the store before running it and, after a restart or a late wake-up, handles the occurrences it missed with its `CatchUp` policy: `SkipMissed`, `FireOnce`, or `FireEach` with a `Limit` and an optional `Within` window. An occurrence counts as missed when it is handled more than a minute late.
- `Scheduler.Handle`, `Handler` and `Firing` run stored entries, and `Scheduler.Save`, `Pause` and `Remove` manage them at run time. An `Entry` has an ID, a namespace, a handler name, a spec, an IANA location, a payload, a paused flag, a catch-up policy and run marks (`LastFired`, `NextRun`). New entries first fire after they are saved; changing the spec or location, or resuming, reschedules from now. Other replicas pick changes up within `Scheduler.PollInterval` (10 seconds by default), and a paused, removed or rescheduled entry never fires on any replica after the change.
- `ParseSchedule` reads the text form of stored schedules: cron expressions and presets, `@every <duration>`, `@once <RFC 3339 instant>`, and unions separated by semicolons.
- `Scheduled(ctx)` returns the scheduled instant of the current run.
- `Event.Entry` and an `entry` log attribute identify runs of stored entries. Leases of entries are held under `<handler>/<id>`.
- `ErrNotFound` (`TICK_NOT_FOUND`) and `ErrInvalid` (`TICK_INVALID`).
- `make integration` runs the PostgreSQL store against a disposable PostgreSQL 18.7 container.

### Changed

- `Job` has two new fields, so unkeyed `Job` literals no longer compile; use field names.
- The README no longer sends work that must survive a restart to a persistent job queue; it describes durable schedules and their at-most-once guarantee instead.

## [0.2.1] - 2026-12-15

Released as `v0.2.1`.

- Include lease acquisition in the run deadline and never start work with an expired lease.

## [0.2.0] - 2026-12-14

Released as `v0.2.0`.

### Added

- `Holder`, an optional extension of `Claimer`. When `Scheduler.Claimer` implements it, a `Skip` job with a positive `Timeout` holds a lease on its name, lasting the `Timeout`, for each run, so no replica starts it while another replica is still running it; such occurrences report `Overlapped`. `Start` logs a warning for each `Skip` job without a `Timeout`, which gets no lease. Claimers that do not implement `Holder` behave as before.
- `MemoryClaimer`, an in-memory `Claimer` and `Holder` for tests and schedulers in one process.
- `Scheduler.ShutdownTimeout` bounds the graceful drain that `Run` performs when its context ends. Zero keeps waiting for every started run.

### Changed

- **Behavior change:** `Every(d)` aligns runs to multiples of `d` counted from Go's zero time instead of starting one interval after the scheduler starts. The first run now falls on the next grid point, so it can come sooner than `d` after startup, and `Every(24 * time.Hour)` runs at midnight UTC. After a late wake-up or a wait for a concurrency slot, the job resumes at the next grid point. Use a cron expression for local wall-clock alignment.
- **Behavior change:** a firing merged into a run that is waiting for a concurrency slot now reports `Overlapped`, as the `Overlap` and `Outcome` documentation already stated. Before, it produced no event.
- **Behavior change:** when a job or a `Claimer` panics, `Event.Err` has a single-line message (`tick: <job>: panic: <value>`) and carries the panicking goroutine's stack as its `stack` log attribute. Before, the message embedded the whole stack. The error still matches the `conc.Panic`.
- **Behavior change:** `Start` returns an error for a negative `MaxConcurrent` instead of panicking, like its other configuration errors.
- `Add` panics on a zero `Spec`, such as a configuration field that was never set, instead of registering a job that never runs.
- A timer waits at most a minute before checking the wall clock again, so a wall-clock change or a suspended machine delays a firing by at most that much instead of by the size of the change.
- The `Overlap`, `Claimer` and README documentation state that the overlap policy applies within one scheduler unless the `Claimer` implements `Holder`: a claim covers one occurrence, so another replica can otherwise start the next occurrence while a run is still active.

### Fixed

- A `Schedule` that returns an instant not strictly after its argument is logged and stops its job, as a panicking `Schedule` does. Before, the job fired in a busy loop.
- `Every` combined with `Scheduler.Claimer` now deduplicates across replicas started at different times. Previously each replica derived its instants from its own start, so every claim key was unique and all replicas ran every occurrence. The `Claimer` documentation states that schedules must produce the same instants on every replica.

## [0.1.1] - 2026-12-09

### Changed

- Use `fp` for scheduled and queued occurrences internally. The public API and behavior are unchanged.
- Removed the `internal/crontest` module. The root test suite now checks cron schedules against robfig/cron v3.0.1 sequences recorded in `testdata/cron_reference.tsv`.

## [0.1.0] - 2026-12-06

### Added

- Fixed intervals, daily and weekly wall times, one-shot schedules and per-job time zones.
- Five- and six-field cron with text encoding for configuration, calendar presets and explicit behavior across daylight saving changes.
- A zero-value scheduler with three overlap policies, a shared concurrency limit, job timeouts, panic and Goexit reporting, and graceful or forced shutdown.
- An optional per-occurrence claim interface for replicas, structured outcome events and context attributes for slog through obs.
- Runnable examples for standalone jobs, overlap, replica claims and service lifecycle integration.
- A robfig/cron comparison suite, parser fuzzing, deterministic scheduler tests and a 95% library coverage gate.
- Requires Go 1.27 or later. The core depends on conc, errs and resil. `LogAttrs` matches `obs.AttrFunc` without importing obs.

### Fixed

- A queued occurrence claims when it fires instead of when the previous run finishes, so a long previous run no longer makes it fail with an expired claim window.
- Graceful shutdown no longer starts runs that were still waiting for a concurrency slot. They report `Canceled`.
- A panic in `Scheduler.Observe` or in a `Schedule` no longer crashes the process. It is logged through `Scheduler.Logger`; a panicking schedule stops only its own job.
- Calendar schedules search eight years ahead, so `0 0 29 2 *` keeps running across the 2100 gap between leap days.
- A slow replica and a queued occurrence use the original claim deadline. The scheduler and shared claim store reject expired windows so completed runs cannot be claimed again.
- Firings missed while a job waits for a global concurrency slot coalesce. The next firing advances from the time capacity becomes available.
- A job deadline firing during result processing reports `TimedOut`. Shutdown interrupting a claim reports `Canceled` and preserves the cause.
- `Event.Job` and `Event.Scheduled` identify the occurrence even when the job returns errors with its own attributes. Structured run errors include a `tick` log group.
- Cron accepts positive steps up to the maximum `uint64` value. Extra fields point to the first unexpected field's byte offset.
