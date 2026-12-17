//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// pausingStock stops the first FindBySKU (the read the allocation draws
// from) until released, after signalling that it got there.
type pausingStock struct {
	ports.StockRepo
	reached, resume chan struct{}
	paused          bool
}

func (s *pausingStock) FindBySKU(ctx context.Context, sku shared.SKU) ([]*stock.StockUnit, error) {
	if !s.paused {
		s.paused = true
		close(s.reached)
		<-s.resume
	}
	return s.StockRepo.FindBySKU(ctx, sku)
}

func (f guardFixture) reserveAt(stockRepo ports.StockRepo, now time.Time) *usecases.ReserveStock {
	uc := f.reserve(f.res)
	uc.Stock, uc.Clock, uc.Timeout = stockRepo, &fixedClock{t: now}, time.Minute
	return uc
}

// Two requests of one demand, each inside a request transaction as the
// Idempotency-Key middleware binds it. The later one (its clock is past the
// timeout of the demand's first reservation) lazy-expires that reservation,
// releasing stock on the unit both draw from; the earlier one has nothing to
// expire. Neither may deadlock: the demand lock is the first lock of the
// transaction that expires and commits, so the second request waits for it
// holding nothing, then decides on fresh rows and reserves.
func TestPostgres_DemandGuard_LazyExpiryUnderARequestTransaction_DoesNotDeadlock(t *testing.T) {
	f := newGuardFixture(t, "IT-GUARD-EXP")
	ctx := context.Background()
	sku, _ := shared.NewSKU("IT-GUARD-EXP")
	const demand = "it-guard-exp"
	t0 := time.Now().UTC().Truncate(time.Second)
	one, two, three := 1, 2, 3
	first, err := f.reserveAt(f.stock, t0).ExecuteFor(ctx, usecases.ReserveRequest{SKU: sku, Quantity: mustQty(t, 4), DemandRef: demand, LineNo: &one})
	if err != nil {
		t.Fatal(err)
	}

	uow := postgres.NewUnitOfWork(f.pool)
	inRequestTx := func(uc *usecases.ReserveStock, qty int, line *int) <-chan error {
		done := make(chan error, 1)
		req := usecases.ReserveRequest{SKU: sku, Quantity: mustQty(t, qty), DemandRef: demand, LineNo: line}
		go func() {
			done <- uow.Execute(ctx, func(ctx context.Context) error {
				_, err := uc.ExecuteFor(ctx, req)
				return err
			})
		}()
		return done
	}
	pause := &pausingStock{StockRepo: f.stock, reached: make(chan struct{}), resume: make(chan struct{})}
	late := inRequestTx(f.reserveAt(pause, t0.Add(2*time.Minute)), 3, &two)
	<-pause.reached // the late request has expired the first reservation
	early := inRequestTx(f.reserveAt(f.stock, t0.Add(30*time.Second)), 2, &three)
	time.Sleep(500 * time.Millisecond) // the early request is now waiting
	close(pause.resume)

	for _, r := range []struct {
		name string
		ch   <-chan error
	}{{"late", late}, {"early", early}} {
		select {
		case err := <-r.ch:
			if err != nil {
				t.Fatalf("%s request: %v", r.name, err)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("%s request never returned", r.name)
		}
	}
	expired, err := f.res.FindByID(ctx, first.ID())
	if err != nil || expired.Status() != reservation.StatusExpired {
		t.Fatalf("first reservation %v (%v), want EXPIRED", expired, err)
	}
	if active := f.count(t, `SELECT count(*) FROM reservations WHERE demand_ref = $1 AND status = 'ACTIVE'`, demand); active != 2 {
		t.Fatalf("%d ACTIVE reservations, want 2", active)
	}
	unit, err := f.stock.FindByID(ctx, "su-IT-GUARD-EXP")
	if err != nil || unit.Reserved().Int() != 5 {
		t.Fatalf("unit reserved %v (%v), want 5", unit.Reserved(), err)
	}
}
