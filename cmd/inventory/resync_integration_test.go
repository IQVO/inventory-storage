//go:build integration

package main

import (
	"context"
	"testing"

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

	// The startup run's advisory lock: one holder at a time, free again after release.
	first, second := advisoryLocker{pool: pool, key: startupResyncLockKey}, advisoryLocker{pool: pool, key: startupResyncLockKey}
	release, ok, err := first.TryLock(ctx)
	if err != nil || !ok {
		t.Fatalf("first TryLock = %v, %v; want the lock", ok, err)
	}
	if _, held, err := second.TryLock(ctx); err != nil || held {
		t.Fatalf("second TryLock while held = %v, %v; want skipped", held, err)
	}
	release()
	release2, ok, err := second.TryLock(ctx)
	if err != nil || !ok {
		t.Fatalf("TryLock after release = %v, %v; want the lock", ok, err)
	}
	release2()
}
