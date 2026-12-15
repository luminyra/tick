package tick

import (
	"context"
	"log/slog"
	"time"
)

type runContextKey struct{}

type runInfo struct {
	job       string
	entry     string
	scheduled time.Time
	key       string
}

// LogAttrs extracts job, scheduled and run attributes from a job context for
// use with github.com/luminyra/obs.NewHandler or any handler that adds
// attributes from the context, and an entry attribute in the run of a stored
// entry. The run identifier is the occurrence's claim key. LogAttrs returns
// nil outside a scheduled run.
func LogAttrs(ctx context.Context) []slog.Attr {
	info, ok := ctx.Value(runContextKey{}).(runInfo)
	if !ok {
		return nil
	}
	attrs := []slog.Attr{
		slog.String("job", info.job),
		slog.Time("scheduled", info.scheduled),
		slog.String("run", info.key),
	}
	if info.entry != "" {
		attrs = append(attrs, slog.String("entry", info.entry))
	}
	return attrs
}

// Scheduled returns the scheduled instant of the occurrence that a job
// context belongs to, which tells a caught-up run of a Durable job which
// occurrence it is making up for. It reports false outside a scheduled run.
func Scheduled(ctx context.Context) (time.Time, bool) {
	info, ok := ctx.Value(runContextKey{}).(runInfo)
	return info.scheduled, ok
}
