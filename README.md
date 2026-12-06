# tick

tick runs scheduled jobs inside a Go service: fixed intervals, daily and weekly times, and cron expressions, with overlap policies, timeouts, panic recovery, daylight saving time handling and deduplication across replicas.

> **Status: design.** Nothing is implemented yet. The design is in [DESIGN.md](DESIGN.md) (in Chinese).

## Planned highlights

- **Plain Go jobs.** Every job is a `func(context.Context) error`; no reflection.
- **Fits srv.** A `Scheduler` satisfies `srv.Endpoint`, so `app.Add(srv.Serve("jobs", sched))` manages its lifecycle without tick importing srv.
- **Predictable timing.** No drift between runs, missed runs coalesce into one, and runs inside a daylight saving time gap happen once right after the change.
- **Explicit overlap.** `Skip`, `Queue` or `Concurrent` per job, plus a scheduler-wide concurrency limit.
- **One run per replica set.** A `Claimer` claims each scheduled run by job name and time, so clock skew between replicas cannot run it twice.
- **Observable.** Every run reports an `Event`, and logs written inside a job carry the job name and scheduled time through `obs`.
- **No third-party modules** in the core: only the standard library and Luminyra's `conc`, `errs`, `resil` and `obs`.

## License

[MIT](LICENSE)
