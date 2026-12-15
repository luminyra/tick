//go:build integration

package postgres

import (
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/cask"
)

// openPostgres opens POSTGRES_DSN and returns a store on tables with a
// fresh prefix.
func openPostgres(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_DSN is not set")
	}
	pool, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	db, err := cask.New(pool, cask.Config{Dialect: cask.Postgres})
	if err != nil {
		t.Fatal(err)
	}
	return newStore(t, db, Config{Table: fmt.Sprintf("tick_%d", time.Now().UnixNano())})
}

func TestIntegrationContract(t *testing.T) {
	runContract(t, openPostgres(t))
}

func TestIntegrationScheduling(t *testing.T) {
	runScheduling(t, openPostgres(t))
}
