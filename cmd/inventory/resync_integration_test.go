//go:build integration

package main

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

// The operator subcommand end to end against a real Postgres: it migrates,
// re-emits one RESYNC level per stocked pair of the requested site into the
// outbox, and leaves the other site alone.
func TestRunResyncCommand_EnqueuesResyncLevelsForOneSite(t *testing.T) {
	ctx := context.Background()
	container, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("inventory"),
		tcpostgres.WithUsername("inventory"),
		tcpostgres.WithPassword("inventory"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(container) })
	url, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}
	env := map[string]string{"DATABASE_URL": url, "MIGRATIONS_PATH": migrationsDirForTest(t)}
	get := func(k string) string { return env[k] }

	// First run only migrates (no stock yet) and emits nothing.
	if err := runResyncCommand(ctx, nil, get, quietLogger()); err != nil {
		t.Fatalf("first run: %v", err)
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	for _, stmt := range []string{
		`INSERT INTO bins (id, capacity, occupied) VALUES ('WH1-STOR-AMB-A01-01-01-A', 50, 5), ('WH2-STOR-AMB-A01-01-01-A', 50, 5)`,
		`INSERT INTO stock_units (id, sku, bin_id, quantity, reserved, state) VALUES
			('su-1', 'SKU-1', 'WH1-STOR-AMB-A01-01-01-A', 5, 0, 'AVAILABLE'),
			('su-2', 'SKU-1', 'WH2-STOR-AMB-A01-01-01-A', 5, 0, 'AVAILABLE')`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	if err := runResyncCommand(ctx, []string{"--site", "WH1"}, get, quietLogger()); err != nil {
		t.Fatalf("resync --site WH1: %v", err)
	}
	var n int
	var key string
	if err := pool.QueryRow(ctx,
		`SELECT count(*), COALESCE(max(convert_from(key, 'UTF8')), '') FROM outbox_events WHERE event_type = 'com.warehouse.wms.inventory-storage.stock.BinStockLevelChanged' AND topic = 'warehouse.inventory.events'`,
	).Scan(&n, &key); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if n != 1 || key != "WH1-STOR-AMB-A01-01-01-A:SKU-1" {
		t.Fatalf("outbox has %d level rows (max key %q), want exactly the WH1 pair on the integration topic", n, key)
	}
}

// The startup run's advisory lock lives on its own DIRECT connection (the
// MIGRATIONS_DATABASE_URL DSN), not on the PgBouncer-fronted pool: one holder
// at a time, and after release no advisory lock is left in pg_locks.
func TestAdvisoryLocker_OneHolderOnADirectConnectionAndNothingLeftAfterRelease(t *testing.T) {
	ctx := context.Background()
	container, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("inventory"),
		tcpostgres.WithUsername("inventory"),
		tcpostgres.WithPassword("inventory"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(container) })
	url, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	advisoryLocks := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'`).Scan(&n); err != nil {
			t.Fatalf("count advisory locks: %v", err)
		}
		return n
	}
	lockConns := func(want int) {
		t.Helper()
		var n int
		for i := 0; i < 50; i++ {
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE application_name = 'inventory-storage-startup-resync-lock'`).Scan(&n); err != nil {
				t.Fatalf("count lock connections: %v", err)
			}
			if n == want {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("%d lock connections open, want %d", n, want)
	}

	first, second := advisoryLocker{dsn: url, key: startupResyncLockKey}, advisoryLocker{dsn: url, key: startupResyncLockKey}
	release, ok, err := first.TryLock(ctx)
	if err != nil || !ok {
		t.Fatalf("first TryLock = %v, %v; want the lock", ok, err)
	}
	if n := advisoryLocks(); n != 1 {
		t.Fatalf("%d advisory locks while held, want 1", n)
	}
	if _, held, err := second.TryLock(ctx); err != nil || held {
		t.Fatalf("second TryLock while held = %v, %v; want skipped", held, err)
	}
	lockConns(1) // the refused locker closed its connection
	release()
	if n := advisoryLocks(); n != 0 {
		t.Fatalf("%d advisory locks left after release, want 0", n)
	}
	lockConns(0) // release closed the holder's connection
	release2, ok, err := second.TryLock(ctx)
	if err != nil || !ok {
		t.Fatalf("TryLock after release = %v, %v; want the lock", ok, err)
	}
	release2()
}
