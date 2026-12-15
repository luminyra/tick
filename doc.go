// Package tick runs scheduled jobs inside a Go process.
//
// Construct a [Scheduler], register jobs with [Scheduler.Add], and call
// [Scheduler.Run] with the context that controls the service. A scheduler
// also provides Start, Wait, Shutdown and Close for service managers.
//
// # Schedules
//
// Use [Every] for elapsed intervals, [Once] for a single instant, and
// [Daily], [Weekly] or [Parse] for calendar times. A [Spec] accepts five
// cron fields or six with seconds first. Calendar schedules use the
// scheduler's location (time.Local by default). Wrap one in [In] to use
// another location. Runs in a daylight saving gap coalesce at the switch.
// Repeated wall-clock times run in the first occurrence.
//
// # Running jobs
//
// Jobs receive a context and return an error. Use it for work that should
// stop when the job times out or the scheduler closes. [LogAttrs] exposes
// the current run to context-aware log handlers. Set Scheduler.Observe to
// collect [Event] values and Scheduler.Claimer to coordinate the same
// occurrence across multiple schedulers.
//
// # Durable schedules
//
// Set Scheduler.Store to keep schedules across restarts. A [Job] with
// Durable set records each occurrence in the Store, and after a restart
// handles the occurrences it missed according to its [CatchUp] policy.
// Schedules created at run time, such as reminders that users set, are
// stored as [Entry] values with [Scheduler.Save] and run by the [Handler]
// registered under their Handler name with [Scheduler.Handle]. Replicas that
// share a Store fire each occurrence once. [MemoryStore] keeps everything in
// memory; github.com/luminyra/tick/postgres keeps it in PostgreSQL.
package tick
