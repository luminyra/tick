# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

- `Holder`, an optional extension of `Claimer`. When `Scheduler.Claimer` implements it, a `Skip` job with a positive `Timeout` holds a lease on its name, lasting the `Timeout`, for each run, so no replica starts it while another replica is still running it; such occurrences report `Overlapped`. `Start` logs a warning for each `Skip` job without a `Timeout`, which gets no lease. Claimers that do not implement `Holder` behave as before.
- `MemoryClaimer`, an in-memory `Claimer` and `Holder` for tests and schedulers in one process.

- Fixed intervals, daily and weekly wall times, one-shot schedules and per-job time zones.
- Five- and six-field cron with text encoding for configuration, calendar presets and explicit behavior across daylight saving changes.
- A zero-value scheduler with three overlap policies, a shared concurrency limit, job timeouts, panic and Goexit reporting, and graceful or forced shutdown.
- An optional per-occurrence claim interface for replicas, structured outcome events and context attributes for slog through obs.
- Runnable examples for standalone jobs, overlap, replica claims and service lifecycle integration.
- A robfig/cron comparison suite, parser fuzzing, deterministic scheduler tests and a 95% library coverage gate.
- Requires Go 1.27 or later. The core depends on conc, errs and resil. `LogAttrs` matches `obs.AttrFunc` without importing obs.

### Fixed

- A `Schedule` that returns an instant not strictly after its argument is logged and stops its job, as a panicking `Schedule` does. Before, the job fired in a busy loop.

- A queued occurrence claims when it fires instead of when the previous run finishes, so a long previous run no longer makes it fail with an expired claim window.
- Graceful shutdown no longer starts runs that were still waiting for a concurrency slot. They report `Canceled`.
- A panic in `Scheduler.Observe` or in a `Schedule` no longer crashes the process. It is logged through `Scheduler.Logger`; a panicking schedule stops only its own job.
- Calendar schedules search eight years ahead, so `0 0 29 2 *` keeps running across the 2100 gap between leap days.
- A slow replica and a queued occurrence use the original claim deadline. The scheduler and shared claim store reject expired windows so completed runs cannot be claimed again.
- Firings missed while a job waits for a global concurrency slot coalesce. The next firing advances from the time capacity becomes available.
- A job deadline firing during result processing reports `TimedOut`. Shutdown interrupting a claim reports `Canceled` and preserves the cause.
- `Event.Job` and `Event.Scheduled` identify the occurrence even when the job returns errors with its own attributes. Structured run errors include a `tick` log group.
- Cron accepts positive steps up to the maximum `uint64` value. Extra fields point to the first unexpected field's byte offset.
