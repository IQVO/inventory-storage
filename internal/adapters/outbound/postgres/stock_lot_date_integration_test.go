//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
	"github.com/claudioed/inventory-storage/internal/testsupport/repocontract"
)

func lotDateExec(t *testing.T, pool *pgxpool.Pool, stmt string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), stmt, args...); err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
}

// lotDateRow is a row's stored lot and date as text, "-" for NULL.
func lotDateRow(t *testing.T, pool *pgxpool.Pool, id string) string {
	t.Helper()
	var s string
	if err := pool.QueryRow(context.Background(),
		`SELECT COALESCE(lot, '-') || '|' || COALESCE(to_char(expires_on, 'YYYY-MM-DD'), '-') FROM stock_units WHERE id = $1`, id).Scan(&s); err != nil {
		t.Fatalf("read %s: %v", id, err)
	}
	return s
}

func TestStockRepo_LotDateContract(t *testing.T) {
	pool := outboxDB(t)
	lotDateExec(t, pool, `INSERT INTO bins (id, capacity, occupied) VALUES ($1, 100, 30)`, repocontract.StockLotDateBin.String())
	repocontract.StockLotDateContract(t, postgres.NewStockRepo(pool))

	// What is not recorded is NULL, never an empty string.
	for id, want := range map[string]string{"su-dated": "-|-", "su-lot-only": "L-1|-", "su-date-only": "-|2028-02-29", "su-day-00": "L-2|2027-02-28", "su-siteless": "L-1|2027-03-15"} {
		if got := lotDateRow(t, pool, id); got != want {
			t.Fatalf("%s stored %s, want %s", id, got, want)
		}
	}
}

// A row whose lot breaks the domain rule is an error naming the unit, never a
// unit that silently lost its lot.
func TestStockRepo_ACorruptLotIsAnError(t *testing.T) {
	pool := outboxDB(t)
	lotDateExec(t, pool, `INSERT INTO bins (id, capacity, occupied) VALUES ('B-1', 10, 3)`)
	lotDateExec(t, pool, `INSERT INTO stock_units (id, sku, bin_id, quantity, reserved, state, lot) VALUES ('su-bad', 'SKU-1', 'B-1', 3, 0, 'AVAILABLE', repeat('L', 21))`)
	if _, err := postgres.NewStockRepo(pool).FindByID(context.Background(), "su-bad"); !errors.Is(err, stock.ErrInvalidLot) {
		t.Fatalf("err = %v, want ErrInvalidLot", err)
	}
}

// The statements the release before migration 0047 runs on stock_units, word
// for word: during a rolling deploy its pods work on the new schema.
const (
	previousStockSave = `
		INSERT INTO stock_units (id, sku, bin_id, quantity, reserved, state, site_id, version, owner_ref, pack_state, container_lpn)
		VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7, ''), $8, NULLIF($10, ''), NULLIF($11, ''), NULLIF($12, ''))
		ON CONFLICT (id) DO UPDATE SET
			sku = EXCLUDED.sku, bin_id = EXCLUDED.bin_id,
			quantity = EXCLUDED.quantity, reserved = EXCLUDED.reserved, state = EXCLUDED.state,
			site_id = COALESCE(EXCLUDED.site_id, stock_units.site_id),
			version = stock_units.version + 1
		WHERE stock_units.version = $9
	`
	previousStockSelect = `SELECT id, sku, bin_id, quantity, reserved, state, site_id, version, owner_ref, pack_state, container_lpn FROM stock_units WHERE id = $1`
)

// previousReleaseSaves saves a unit of quantity qty loaded at version the way
// the previous release does, and reads it back with its SELECT.
func previousReleaseSaves(t *testing.T, pool *pgxpool.Pool, id string, qty, version int) {
	t.Helper()
	ctx := context.Background()
	tag, err := pool.Exec(ctx, previousStockSave, id, "SKU-1", "B-1", qty, 0, "AVAILABLE", "", version, version, "", "", "")
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("previous release save %s: %d rows, %v", id, tag.RowsAffected(), err)
	}
	var gotID, sku, bin, state string
	var gotQty, reserved, gotVersion int
	var site, owner, pack, lpn *string
	if err := pool.QueryRow(ctx, previousStockSelect, id).Scan(&gotID, &sku, &bin, &gotQty, &reserved, &state, &site, &gotVersion, &owner, &pack, &lpn); err != nil || gotQty != qty {
		t.Fatalf("previous release read %s: quantity %d, %v", id, gotQty, err)
	}
}

// schemaAt0046 is a private database migrated to 0046, its migrator and a pool.
func schemaAt0046(t *testing.T) (*migrate.Migrate, *pgxpool.Pool) {
	t.Helper()
	url := emptyDB(t)
	m, err := migrate.New("file://"+migrationsDir(t), url)
	if err != nil {
		t.Fatalf("migrate.New: %v", err)
	}
	t.Cleanup(func() { _, _ = m.Close() })
	if err := m.Migrate(46); err != nil {
		t.Fatalf("migrate to 0046: %v", err)
	}
	pool, err := postgres.NewPool(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return m, pool
}

func lotDateSteps(t *testing.T, m *migrate.Migrate, n int) {
	t.Helper()
	if err := m.Steps(n); err != nil {
		t.Fatalf("migrate %+d: %v", n, err)
	}
}

// dateUnit records d on a stored undated unit of quantity qty.
func dateUnit(t *testing.T, repo *postgres.StockRepo, id string, qty int, d stock.LotDate) {
	t.Helper()
	unit, err := repo.FindByID(context.Background(), id)
	if err != nil || unit == nil || !unit.LotDate().IsZero() || unit.Quantity().Int() != qty {
		t.Fatalf("%s read by this release: %+v, %v, want %d undated", id, unit, err, qty)
	}
	if err := repo.Save(context.Background(), unit.WithLotDate(d)); err != nil {
		t.Fatal(err)
	}
}

// Migration 0047 is additive and reversible: existing rows stay as they were
// and read undated, the previous release inserts and updates on the new schema
// without touching a recorded lot or date, and down removes both columns.
func TestMigration0047_UpDownAndThePreviousReleaseKeepsWorking(t *testing.T) {
	m, pool := schemaAt0046(t)
	lotDateExec(t, pool, `INSERT INTO bins (id, capacity, occupied) VALUES ('B-1', 100, 3)`)
	previousReleaseSaves(t, pool, "su-old", 3, 1)

	lotDateSteps(t, m, 1)
	if got := lotDateRow(t, pool, "su-old"); got != "-|-" {
		t.Fatalf("existing row after up: %s", got)
	}
	d, err := stock.NewLotDate("L-1", "2027-03-15")
	if err != nil {
		t.Fatal(err)
	}
	dateUnit(t, postgres.NewStockRepo(pool), "su-old", 3, d)
	previousReleaseSaves(t, pool, "su-old", 2, 2)
	previousReleaseSaves(t, pool, "su-new", 5, 1)
	if dated, fresh := lotDateRow(t, pool, "su-old"), lotDateRow(t, pool, "su-new"); dated != "L-1|2027-03-15" || fresh != "-|-" {
		t.Fatalf("after the previous release wrote: dated row %s, new row %s", dated, fresh)
	}

	lotDateSteps(t, m, -1)
	var columns int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM information_schema.columns WHERE table_name = 'stock_units' AND column_name IN ('lot', 'expires_on')`).Scan(&columns); err != nil || columns != 0 {
		t.Fatalf("columns left after down: %d, %v", columns, err)
	}
	previousReleaseSaves(t, pool, "su-old", 1, 3)
	lotDateSteps(t, m, 1)
}
