//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// An exact shortfall rewrites allocation rows (ADR 0062): the share moved off
// a unit entirely must leave no row behind, and a stale version writes nothing.
func TestPostgres_ReservationRepo_ReassignsAllocations(t *testing.T) {
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, migratedDB(t))
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	units := postgres.NewStockRepo(pool)
	repo := postgres.NewReservationRepo(pool)
	bin, err := location.NewBin("A-1-1", 100)
	if err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewLocationRepo(pool).Save(ctx, bin); err != nil {
		t.Fatalf("save bin: %v", err)
	}
	for _, id := range []string{"u1", "u2"} {
		unit, err := stock.NewStockUnit(id, "SKU-1", "A-1-1", mustQty(t, 4))
		if err != nil {
			t.Fatal(err)
		}
		if err := units.Save(ctx, unit); err != nil {
			t.Fatalf("save unit: %v", err)
		}
	}
	created := time.Now().UTC().Truncate(time.Second)
	for i, id := range []string{"r-old", "r-new"} {
		res, err := reservation.New(id, "SKU-1", 2, id, []reservation.Allocation{{StockUnitID: "u1", BinID: "A-1-1", Quantity: 2}}, created.Add(time.Duration(i)*time.Second), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.Save(ctx, res); err != nil {
			t.Fatalf("save reservation: %v", err)
		}
	}

	holders, err := repo.FindActiveByStockUnit(ctx, "u1")
	if err != nil || len(holders) != 2 || holders[0].ID() != "r-new" {
		t.Fatalf("holders=%v err=%v, want r-new first", holders, err)
	}
	res := holders[0]
	res.MoveAllocation("u1", "u2", shared.Quantity(2))
	if err := repo.SaveAllocations(ctx, res); err != nil {
		t.Fatalf("save allocations: %v", err)
	}
	got, err := repo.FindByID(ctx, "r-new")
	if err != nil || len(got.Allocations()) != 1 || got.Allocations()[0].StockUnitID != "u2" {
		t.Fatalf("allocations=%+v err=%v, want only u2", got.Allocations(), err)
	}
	if err := repo.SaveAllocations(ctx, res); !errors.Is(err, usecases.ErrConcurrentModification) {
		t.Fatalf("stale write err=%v, want ErrConcurrentModification", err)
	}

	// A short pick stores the reduced quantity, then the status (ADR 0068).
	for _, want := range []struct {
		status reservation.Status
		left   int
	}{{reservation.StatusActive, 1}, {reservation.StatusConfirmed, 1}} {
		got, err = repo.FindByID(ctx, "r-new")
		if err != nil {
			t.Fatal(err)
		}
		if err := got.BookPicked("u2", 1); err != nil {
			t.Fatal(err)
		}
		if err := repo.SaveAllocations(ctx, got); err != nil {
			t.Fatalf("save booked: %v", err)
		}
		got, err = repo.FindByID(ctx, "r-new")
		if err != nil || got.Status() != want.status || got.Quantity().Int() != want.left {
			t.Fatalf("stored %+v err=%v, want %s %d", got, err, want.status, want.left)
		}
	}
}
