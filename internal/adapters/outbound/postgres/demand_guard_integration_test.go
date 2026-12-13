//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// gatedReservations makes the first n FindByDemandRef calls (the fast path
// of n requests) wait for each other, so all n requests have passed the
// fast path before any of them commits.
type gatedReservations struct {
	ports.ReservationRepo
	mu      sync.Mutex
	arrived int
	n       int
	gate    chan struct{}
}

func (r *gatedReservations) FindByDemandRef(ctx context.Context, ref string) ([]*reservation.Reservation, error) {
	found, err := r.ReservationRepo.FindByDemandRef(ctx, ref)
	r.mu.Lock()
	r.arrived++
	first := r.arrived <= r.n
	if r.arrived == r.n {
		close(r.gate)
	}
	r.mu.Unlock()
	if first {
		<-r.gate
	}
	return found, err
}

type guardFixture struct {
	pool  *pgxpool.Pool
	stock *postgres.StockRepo
	res   *postgres.ReservationRepo
}

func newGuardFixture(t *testing.T, skus ...string) guardFixture {
	t.Helper()
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, migratedDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	f := guardFixture{pool: pool, stock: postgres.NewStockRepo(pool), res: postgres.NewReservationRepo(pool)}
	binID, _ := shared.NewBinId("IT-GUARD-BIN")
	bin, err := location.NewBin(binID, mustQty(t, 1000))
	if err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewLocationRepo(pool).Save(ctx, bin); err != nil {
		t.Fatal(err)
	}
	for _, s := range skus {
		sku, _ := shared.NewSKU(s)
		unit, err := stock.NewStockUnit("su-"+s, sku, binID, mustQty(t, 100))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.stock.Save(ctx, unit); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func (f guardFixture) reserve(reservations ports.ReservationRepo) *usecases.ReserveStock {
	return &usecases.ReserveStock{
		Stock: f.stock, Reservations: reservations, Events: postgres.NewOutboxPublisher(f.pool, stubEncoder{}),
		Clock: &fixedClock{t: time.Now().UTC()}, UnitOfWork: postgres.NewUnitOfWork(f.pool), Guard: postgres.NewDemandGuard(),
	}
}

func (f guardFixture) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func raceN(t *testing.T, uc *usecases.ReserveStock, reqs []usecases.ReserveRequest) []*reservation.Reservation {
	t.Helper()
	got := make([]*reservation.Reservation, len(reqs))
	errs := make([]error, len(reqs))
	var wg sync.WaitGroup
	for i, req := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got[i], errs[i] = uc.ExecuteFor(context.Background(), req)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	return got
}

// Eight identical first attempts through the real pool, all past the fast
// path before any commits: exactly one ACTIVE row, one decrement, one
// StockReserved outbox row, and every caller gets that reservation.
func TestPostgres_DemandGuard_EightIdenticalRequests_HoldTheStockOnce(t *testing.T) {
	const n = 8
	f := newGuardFixture(t, "IT-GUARD-SKU")
	uc := f.reserve(&gatedReservations{ReservationRepo: f.res, n: n, gate: make(chan struct{})})
	sku, _ := shared.NewSKU("IT-GUARD-SKU")
	reqs := make([]usecases.ReserveRequest, n)
	for i := range reqs {
		reqs[i] = usecases.ReserveRequest{SKU: sku, Quantity: mustQty(t, 3), DemandRef: "it-guard-order"}
	}
	got := raceN(t, uc, reqs)
	for i := range got {
		if got[i].ID() != got[0].ID() {
			t.Fatalf("request %d got %s, request 0 got %s", i, got[i].ID(), got[0].ID())
		}
	}
	if active := f.count(t, `SELECT count(*) FROM reservations WHERE demand_ref = $1 AND status = 'ACTIVE'`, "it-guard-order"); active != 1 {
		t.Fatalf("%d ACTIVE reservations, want 1", active)
	}
	if rows := f.count(t, `SELECT count(*) FROM outbox_events WHERE event_type = $1`, shared.NewStockReserved(time.Now(), got[0].ID(), sku, mustQty(t, 3), "it-guard-order").EventName()); rows != 1 {
		t.Fatalf("%d StockReserved outbox rows, want 1", rows)
	}
	unit, err := f.stock.FindByID(context.Background(), "su-IT-GUARD-SKU")
	if err != nil || unit.Reserved().Int() != 3 {
		t.Fatalf("unit reserved %v (%v), want 3", unit.Reserved(), err)
	}
}

// Distinct lines of one demand racing each other both reserve: the guard
// serialises the demand, it never merges its lines.
func TestPostgres_DemandGuard_DistinctLinesOfOneDemand_BothReserve(t *testing.T) {
	f := newGuardFixture(t, "IT-GUARD-A", "IT-GUARD-B")
	uc := f.reserve(&gatedReservations{ReservationRepo: f.res, n: 2, gate: make(chan struct{})})
	a, _ := shared.NewSKU("IT-GUARD-A")
	b, _ := shared.NewSKU("IT-GUARD-B")
	one, two := 1, 2
	got := raceN(t, uc, []usecases.ReserveRequest{
		{SKU: a, Quantity: mustQty(t, 2), DemandRef: "it-guard-lines", LineNo: &one},
		{SKU: b, Quantity: mustQty(t, 2), DemandRef: "it-guard-lines", LineNo: &two},
	})
	if got[0].ID() == got[1].ID() {
		t.Fatalf("line 2 was handed line 1's reservation %s", got[0].ID())
	}
	if active := f.count(t, `SELECT count(*) FROM reservations WHERE demand_ref = $1 AND status = 'ACTIVE'`, "it-guard-lines"); active != 2 {
		t.Fatalf("%d ACTIVE reservations, want 2", active)
	}
}

// Lock order barrier: a request waiting for a demand lock holds no row lock.
// While one transaction holds demand D's lock, a reservation of D waits, and
// a reservation of another demand on the SAME stock row still commits.
func TestPostgres_DemandGuard_AWaiterHoldsNoStockRowLock(t *testing.T) {
	f := newGuardFixture(t, "IT-GUARD-ROW")
	sku, _ := shared.NewSKU("IT-GUARD-ROW")
	uow := postgres.NewUnitOfWork(f.pool)
	held, done := make(chan struct{}), make(chan struct{})
	holder := make(chan error, 1)
	go func() {
		holder <- uow.Execute(context.Background(), func(ctx context.Context) error {
			if _, err := postgres.NewDemandGuard().Lock(ctx, "it-guard-d"); err != nil {
				return err
			}
			close(held)
			<-done
			return nil
		})
	}()
	<-held

	waiter := make(chan error, 1)
	go func() {
		_, err := f.reserve(f.res).Execute(context.Background(), sku, mustQty(t, 1), "it-guard-d")
		waiter <- err
	}()
	select {
	case err := <-waiter:
		t.Fatalf("a reservation of D committed while D was locked: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := f.reserve(f.res).Execute(ctx, sku, mustQty(t, 1), "it-guard-e"); err != nil {
		t.Fatalf("another demand on the same row must not wait for D: %v", err)
	}

	close(done)
	if err := <-holder; err != nil {
		t.Fatal(err)
	}
	// D decided on the row before E moved it, so its save may lose the
	// optimistic check; what matters is that it was not stuck.
	if err := <-waiter; err != nil && !errors.Is(err, usecases.ErrConcurrentModification) {
		t.Fatalf("the waiter of D: %v", err)
	}
}

func TestPostgres_DemandGuard_RefusesALockOutsideATransaction(t *testing.T) {
	if _, err := postgres.NewDemandGuard().Lock(context.Background(), "it-guard-none"); !errors.Is(err, postgres.ErrDemandGuardNoTransaction) {
		t.Fatalf("err = %v, want ErrDemandGuardNoTransaction", err)
	}
}
