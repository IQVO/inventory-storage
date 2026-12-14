//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// Two DIFFERENT demands, no Idempotency-Key. Each has a timed-out
// reservation on the unit the other one draws from next: D lazy-expires on
// unit A and draws on B, E lazy-expires on B and draws on A, both paused
// after their expiry so they write at the same moment. Every stock row of a
// request's scope is written in ascending unit id, so the two never wait on
// each other in a cycle: no 40P01.
func TestPostgres_DemandGuard_CrossDemandLazyExpiry_DoesNotDeadlock(t *testing.T) {
	f := newGuardFixture(t, "IT-CROSS-A", "IT-CROSS-B")
	ctx := context.Background()
	a, _ := shared.NewSKU("IT-CROSS-A")
	b, _ := shared.NewSKU("IT-CROSS-B")
	t0 := time.Now().UTC().Truncate(time.Second)
	if _, err := f.reserveAt(f.stock, t0).Execute(ctx, a, mustQty(t, 4), "it-cross-d"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.reserveAt(f.stock, t0).Execute(ctx, b, mustQty(t, 4), "it-cross-e"); err != nil {
		t.Fatal(err)
	}
	pd := &pausingStock{StockRepo: f.stock, reached: make(chan struct{}), resume: make(chan struct{})}
	pe := &pausingStock{StockRepo: f.stock, reached: make(chan struct{}), resume: make(chan struct{})}
	later := t0.Add(2 * time.Minute)
	dDone, eDone := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := f.reserveAt(pd, later).ExecuteFor(ctx, usecases.ReserveRequest{SKU: b, Quantity: mustQty(t, 1), DemandRef: "it-cross-d"})
		dDone <- err
	}()
	go func() {
		_, err := f.reserveAt(pe, later).ExecuteFor(ctx, usecases.ReserveRequest{SKU: a, Quantity: mustQty(t, 1), DemandRef: "it-cross-e"})
		eDone <- err
	}()
	<-pd.reached
	<-pe.reached
	close(pd.resume)
	close(pe.resume)
	// Both read both rows before either wrote, so the one that writes second
	// may find a row the other changed: that is the optimistic 409 of any
	// cross-demand row race, never a deadlock.
	succeeded := 0
	for name, ch := range map[string]chan error{"D": dDone, "E": eDone} {
		select {
		case err := <-ch:
			switch {
			case err == nil:
				succeeded++
			case !errors.Is(err, usecases.ErrConcurrentModification):
				t.Fatalf("demand %s: %v", name, err)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("demand %s never returned", name)
		}
	}
	if succeeded == 0 {
		t.Fatal("neither demand reserved")
	}
	// The stock rows agree with what is ACTIVE: no half-applied scope.
	held := f.count(t, `SELECT COALESCE(SUM(quantity), 0) FROM reservations WHERE status = 'ACTIVE'`)
	reserved := f.count(t, `SELECT COALESCE(SUM(reserved), 0) FROM stock_units`)
	if held != reserved {
		t.Fatalf("ACTIVE reservations hold %d, stock rows reserve %d", held, reserved)
	}
}

// A refusal decided under the lock (not enough usable stock) without an
// Idempotency-Key still commits the lazy expiry the request made: the
// timed-out reservation is EXPIRED in the database and its stock is usable
// again.
func TestPostgres_DemandGuard_RefusalCommitsTheLazyExpiry(t *testing.T) {
	f := newGuardFixture(t, "IT-REFUSE")
	ctx := context.Background()
	sku, _ := shared.NewSKU("IT-REFUSE")
	t0 := time.Now().UTC().Truncate(time.Second)
	first, err := f.reserveAt(f.stock, t0).Execute(ctx, sku, mustQty(t, 4), "it-refuse")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.reserveAt(f.stock, t0.Add(2*time.Minute)).Execute(ctx, sku, mustQty(t, 500), "it-refuse"); !errors.Is(err, usecases.ErrInsufficientUsable) {
		t.Fatalf("err = %v, want ErrInsufficientUsable", err)
	}
	if status := f.count(t, `SELECT count(*) FROM reservations WHERE id = $1 AND status = 'EXPIRED'`, first.ID()); status != 1 {
		t.Fatal("the lazy expiry was rolled back with the refusal")
	}
	unit, err := f.stock.FindByID(ctx, "su-IT-REFUSE")
	if err != nil || unit.Reserved().Int() != 0 {
		t.Fatalf("unit reserved %v (%v), want 0", unit.Reserved(), err)
	}
}
