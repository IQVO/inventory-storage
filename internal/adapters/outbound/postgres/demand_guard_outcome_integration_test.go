//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// failingNextID makes the decision fail AFTER the draw mutated the units (a
// non-database error, so the transaction itself is not aborted).
type failingNextID struct{ ports.ReservationRepo }

func (failingNextID) NextID(context.Context) (string, error) {
	return "", errors.New("next id failed")
}

// assertStockMatchesActive checks that the stock rows reserve exactly what
// the ACTIVE reservations hold.
func (f guardFixture) assertStockMatchesActive(t *testing.T) {
	t.Helper()
	held := f.count(t, `SELECT COALESCE(SUM(quantity), 0) FROM reservations WHERE status = 'ACTIVE'`)
	reserved := f.count(t, `SELECT COALESCE(SUM(reserved), 0) FROM stock_units`)
	if held != reserved {
		t.Fatalf("ACTIVE reservations hold %d, stock rows reserve %d", held, reserved)
	}
}

// Demand D has a timed-out reservation of 4 on unit U. The next request of D
// expires it, draws 3 on U and then fails at NextID: neither the draw nor the
// expiry may be persisted.
func TestPostgres_DemandGuard_ErrorAfterTheDraw_PersistsNothing(t *testing.T) {
	f := newGuardFixture(t, "IT-ERR-DRAW")
	ctx := context.Background()
	sku, _ := shared.NewSKU("IT-ERR-DRAW")
	t0 := time.Now().UTC().Truncate(time.Second)
	if _, err := f.reserveAt(f.stock, t0).Execute(ctx, sku, mustQty(t, 4), "it-err-draw"); err != nil {
		t.Fatal(err)
	}
	uc := f.reserveAt(f.stock, t0.Add(2*time.Minute))
	uc.Reservations = failingNextID{f.res}
	if _, err := uc.Execute(ctx, sku, mustQty(t, 3), "it-err-draw"); err == nil {
		t.Fatal("want the NextID error")
	}
	f.assertStockMatchesActive(t)
	if active := f.count(t, `SELECT count(*) FROM reservations WHERE status = 'ACTIVE'`); active != 1 {
		t.Fatalf("%d ACTIVE reservations, want the first one still ACTIVE (its expiry rolled back)", active)
	}
}

// Two timed-out reservations of one demand on the SAME unit, then a new
// request: the second expiry must release on top of the first one's release
// (it reads the held-back unit), so the unit reserves exactly the new
// reservation afterwards.
func TestPostgres_DemandGuard_TwoExpiriesOnOneUnit_ReleaseBoth(t *testing.T) {
	f := newGuardFixture(t, "IT-TWO-EXP")
	ctx := context.Background()
	sku, _ := shared.NewSKU("IT-TWO-EXP")
	t0 := time.Now().UTC().Truncate(time.Second)
	one, two := 1, 2
	for _, line := range []*int{&one, &two} {
		if _, err := f.reserveAt(f.stock, t0).ExecuteFor(ctx, reserveLine(sku, 4, "it-two-exp", line)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.reserveAt(f.stock, t0.Add(2*time.Minute)).Execute(ctx, sku, mustQty(t, 3), "it-two-exp"); err != nil {
		t.Fatal(err)
	}
	f.assertStockMatchesActive(t)
	unit, err := f.stock.FindByID(ctx, "su-IT-TWO-EXP")
	if err != nil || unit.Reserved().Int() != 3 {
		t.Fatalf("unit reserved %v (%v), want 3", unit.Reserved(), err)
	}
}

func reserveLine(sku shared.SKU, qty int, demand string, line *int) usecases.ReserveRequest {
	return usecases.ReserveRequest{SKU: sku, Quantity: shared.Quantity(qty), DemandRef: demand, LineNo: line}
}
