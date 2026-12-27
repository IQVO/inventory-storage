//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	outboundkafka "github.com/claudioed/inventory-storage/internal/adapters/outbound/kafka"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/relocation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// seedTwoDates puts 3 of one lot and date and 7 of another in the source bin;
// the later date sits on the unit drawn first.
func seedTwoDates(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	seedRelocationWorld(t, pool)
	lotDateExec(t, pool, `UPDATE stock_units SET quantity = 3, lot = 'L2', expires_on = '2028-01-01' WHERE id = 'su-rel-src'`)
	d, err := stock.NewLotDate("L1", "2027-01-01")
	if err != nil {
		t.Fatal(err)
	}
	unit, _ := stock.NewStockUnit("su-rel-src-2", "SKU-REL", pgRelFrom, 7)
	if err := postgres.NewStockRepo(pool).Save(context.Background(), unit.WithLotDate(d)); err != nil {
		t.Fatal(err)
	}
}

// quantityPerDate is the rows of bin as "lot|date" -> quantity.
func quantityPerDate(t *testing.T, pool *pgxpool.Pool, bin shared.BinId) map[string]int {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT COALESCE(lot, '') || '|' || COALESCE(expires_on::text, ''), quantity FROM stock_units WHERE bin_id = $1`, bin.String())
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string]int{}
	for rows.Next() {
		var key string
		var qty int
		if err := rows.Scan(&key, &qty); err != nil {
			t.Fatal(err)
		}
		if _, twice := got[key]; twice {
			t.Fatalf("two rows of %s in %s", key, bin)
		}
		got[key] = qty
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

func assertPerDate(t *testing.T, pool *pgxpool.Pool, bin shared.BinId, want map[string]int) {
	t.Helper()
	if got := quantityPerDate(t, pool, bin); !reflect.DeepEqual(got, want) {
		t.Fatalf("%s holds %v, want %v", bin, got, want)
	}
}

func TestRelocation_TwoDatesBecomeTwoRowsAndOneEvent(t *testing.T) {
	pool := outboxDB(t)
	seedTwoDates(t, pool)

	rel, err := relocateUseCase(pool, outboundkafka.NewPublisher(nil, nil)).Execute(context.Background(), pgRelocateCmd(pgRelTo, 4))
	if err != nil {
		t.Fatalf("relocate: %v", err)
	}
	assertPerDate(t, pool, pgRelFrom, map[string]int{"L2|2028-01-01": 0, "L1|2027-01-01": 6})
	assertPerDate(t, pool, pgRelTo, map[string]int{"L2|2028-01-01": 3, "L1|2027-01-01": 1})
	assertStockRelocatedOutboxRow(t, pool, rel)

	stored, err := postgres.NewRelocationRepo(pool).FindByID(context.Background(), rel.ID())
	if err != nil || stored == nil {
		t.Fatalf("FindByID: %v, %v", stored, err)
	}
	if !reflect.DeepEqual(stored.Legs(), rel.Legs()) || stored.DestinationStockUnitID() != rel.DestinationStockUnitID() {
		t.Fatalf("stored %+v to %s, want %+v to %s", stored.Legs(), stored.DestinationStockUnitID(), rel.Legs(), rel.DestinationStockUnitID())
	}
	for i, want := range []string{"L2|2028-01-01", "L1|2027-01-01"} {
		if got := lotDateRow(t, pool, stored.Legs()[i].DestinationStockUnitID); got != want {
			t.Fatalf("leg %d went to a unit of %s, want %s", i, got, want)
		}
	}
}

func TestRelocation_ARejectedMoveOfTwoDatesWritesNothing(t *testing.T) {
	pool := outboxDB(t)
	seedTwoDates(t, pool)
	lotDateExec(t, pool, `UPDATE bins SET capacity = 3 WHERE id = '`+pgRelTo.String()+`'`)

	_, err := relocateUseCase(pool, outboundkafka.NewPublisher(nil, nil)).Execute(context.Background(), pgRelocateCmd(pgRelTo, 4))
	if !errors.Is(err, location.ErrBinFull) {
		t.Fatalf("err = %v, want ErrBinFull", err)
	}
	assertPerDate(t, pool, pgRelFrom, map[string]int{"L2|2028-01-01": 3, "L1|2027-01-01": 7})
	assertPerDate(t, pool, pgRelTo, map[string]int{})
	if n := ctCount(t, pool, `SELECT count(*) FROM relocations`); n != 0 || len(relocatedOutboxRows(t, pool)) != 0 {
		t.Fatalf("a rejected move wrote %d relocations and %d events", n, len(relocatedOutboxRows(t, pool)))
	}
}

// The previous release wrote legs with two keys and one destination on the row.
func TestRelocationRepo_ALegStoredWithoutADestinationReadsAsTheRows(t *testing.T) {
	pool := outboxDB(t)
	lotDateExec(t, pool, `INSERT INTO relocations
		(id, site_code, sku, from_bin, to_bin, quantity, reason, source_ref, legs, destination_stock_unit_id, occurred_at)
		VALUES ('rel-old', 'WH1', 'SKU-REL', '`+pgRelFrom.String()+`', '`+pgRelTo.String()+`', 5, 'MANUAL', '',
		'[{"stock_unit_id": "su-1", "quantity": 2}, {"stock_unit_id": "su-2", "quantity": 3}]', 'su-dest', now())`)
	got, err := postgres.NewRelocationRepo(pool).FindByID(context.Background(), "rel-old")
	if err != nil || got == nil {
		t.Fatalf("FindByID: %v, %v", got, err)
	}
	want := []relocation.Leg{
		{StockUnitID: "su-1", Quantity: 2, DestinationStockUnitID: "su-dest"},
		{StockUnitID: "su-2", Quantity: 3, DestinationStockUnitID: "su-dest"},
	}
	if !reflect.DeepEqual(got.Legs(), want) || got.DestinationStockUnitID() != "su-dest" {
		t.Fatalf("legs %+v to %s, want %+v", got.Legs(), got.DestinationStockUnitID(), want)
	}
}

// Two cases of one SKU, two dates: stowed, then both broken into one bin.
// A unit stowed undated by the previous release is dated from its container.
func TestContainer_LotAndDateSurviveStowAndBreak(t *testing.T) {
	w := newCTWorld(t)
	w.declare(t)
	w.line(t, "ev-l1", "R-1", 24)
	w.carton(t, "ev-c1", "R-1", "LPN-1")
	w.carton(t, "ev-c2", "R-1", "LPN-2")
	lotDateExec(t, w.pool, `UPDATE containers SET lot = 'L2', expiry = '2027-04-00' WHERE lpn = 'LPN-2'`)
	for _, lpn := range []string{"LPN-1", "LPN-2"} {
		if _, err := w.stow.Execute(context.Background(), lpn, ctCaseBin); err != nil {
			t.Fatalf("stow %s: %v", lpn, err)
		}
	}
	assertPerDate(t, w.pool, ctCaseBin, map[string]int{"L1|2027-03-01": 12, "L2|2027-04-30": 12})

	lotDateExec(t, w.pool, `UPDATE stock_units SET lot = NULL, expires_on = NULL WHERE container_lpn = 'LPN-1'`)
	for _, lpn := range []string{"LPN-1", "LPN-2"} {
		if _, err := w.brk.Execute(context.Background(), lpn, ctLooseBin); err != nil {
			t.Fatalf("break %s: %v", lpn, err)
		}
	}
	assertPerDate(t, w.pool, ctLooseBin, map[string]int{"L1|2027-03-01": 12, "L2|2027-04-30": 12})
}
