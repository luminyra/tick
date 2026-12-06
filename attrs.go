package tick

import (
	"context"
	"log/slog"
	"time"
)

type runContextKey struct{}

type runInfo struct {
	job       string
	scheduled time.Time
	key       string
}

// LogAttrs extracts job, scheduled and run attributes from a job context for
// use with github.com/luminyra/obs.NewHandler or any handler that adds
// attributes from the context. The run identifier is the occurrence's claim
// key. LogAttrs returns nil outside a scheduled run.
func LogAttrs(ctx context.Context) []slog.Attr {
	info, ok := ctx.Value(runContextKey{}).(runInfo)
	if !ok {
		return nil
	}
	return []slog.Attr{
		slog.String("job", info.job),
		slog.Time("scheduled", info.scheduled),
		slog.String("run", info.key),
	}
}
