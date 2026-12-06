package tick_test

import (
	"testing"
	"time"

	"github.com/luminyra/tick"
)

func BenchmarkNext(b *testing.B) {
	start := time.Date(2026, time.December, 6, 12, 0, 0, 0, time.UTC)
	for _, expr := range []string{"* * * * * *", "0 9 * * MON-FRI", "0 0 29 FEB *", "0 0 30 FEB *"} {
		b.Run(expr, func(b *testing.B) {
			rule := tick.MustParse(expr)
			for b.Loop() {
				rule.Next(start)
			}
		})
	}
}
