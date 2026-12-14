//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/postgres"
	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/allocation"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

type fixedForward struct{ faces allocation.ForwardFaces }

func (f fixedForward) ForwardFacesFor(context.Context, shared.SKU) (allocation.ForwardFaces, error) {
	return f.faces, nil
}

// pauseAfterFirstSave stops right after the first stock save (its row lock
// held) until released.
type pauseAfterFirstSave struct {
	ports.StockRepo
	saved, resume chan struct{}
	done          bool
}

func (s *pauseAfterFirstSave) Save(ctx context.Context, unit *stock.StockUnit) error {
	if err := s.StockRepo.Save(ctx, unit); err != nil {
		return err
	}
	if !s.done {
		s.done = true
		close(s.saved)
		<-s.resume
	}
	return nil
}

// creationOrder hands a reservation back with its allocations in the order
// they were drawn (forward face first), as a repository that does not sort
// them would (the memory repo); the Postgres repo happens to load them by
// stock unit id. The writers must not depend on that.
type creationOrder struct{ ports.ReservationRepo }

func (r creationOrder) FindByID(ctx context.Context, id string) (*reservation.Reservation, error) {
	res, err := r.ReservationRepo.FindByID(ctx, id)
	if res == nil || err != nil {
		return res, err
	}
	allocs := res.Allocations()
	reversed := make([]reservation.Allocation, 0, len(allocs))
	for i := len(allocs) - 1; i >= 0; i-- {
		reversed = append(reversed, allocs[i])
	}
	return reservation.RehydrateForLine(res.ID(), res.SKU(), res.Quantity(), res.DemandRef(), res.LineNo(), reversed,
		res.Status(), res.CreatedAt(), res.ExpiresAt(), res.Version()).ForOwner(res.OwnerRef()), nil
}

// A revoke and a reservation request of another demand write the same two
// stock rows. The revoked reservation was drawn forward face first, so its
// allocations are [higher id, lower id]; the reservation request writes in
// ascending unit id. Every writer of stock rows writes in ascending unit id
// (ADR 0059), so the revoke, paused after its first save, holds the LOWER
// row and the request waits for it holding nothing: no 40P01.
func TestPostgres_RevokeAndAReservationOfAnotherDemand_DoNotDeadlock(t *testing.T) {
	f := newGuardFixture(t)
	ctx := context.Background()
	sku, _ := shared.NewSKU("IT-ORD-SKU")
	for _, u := range []struct{ unit, bin string }{{"su-ord-a", "IT-ORD-BIN-1"}, {"su-ord-b", "IT-ORD-BIN-2"}} {
		binID, _ := shared.NewBinId(u.bin)
		bin, err := location.NewBin(binID, mustQty(t, 100))
		if err != nil {
			t.Fatal(err)
		}
		if err := postgres.NewLocationRepo(f.pool).Save(ctx, bin); err != nil {
			t.Fatal(err)
		}
		unit, err := stock.NewStockUnit(u.unit, sku, binID, mustQty(t, 10))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.stock.Save(ctx, unit); err != nil {
			t.Fatal(err)
		}
	}
	t0 := time.Now().UTC().Truncate(time.Second)
	forward := fixedForward{allocation.NewForwardFaces("IT-ORD-BIN-2")}
	withForward := func(uc *usecases.ReserveStock) *usecases.ReserveStock { uc.Forward = forward; return uc }
	// E holds 3 on B (to be lazily expired), R holds 7 on B and 5 on A.
	if _, err := withForward(f.reserveAt(f.stock, t0)).Execute(ctx, sku, mustQty(t, 3), "it-ord-e"); err != nil {
		t.Fatal(err)
	}
	r, err := withForward(f.reserveAt(f.stock, t0)).Execute(ctx, sku, mustQty(t, 12), "it-ord-r")
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Allocations()[0].StockUnitID; got != "su-ord-b" {
		t.Fatalf("fixture: R's first allocation is %s, want the forward face su-ord-b", got)
	}

	pause := &pauseAfterFirstSave{StockRepo: f.stock, saved: make(chan struct{}), resume: make(chan struct{})}
	revoke := &usecases.RevokeReservation{Stock: pause, Reservations: creationOrder{f.res}, Events: postgres.NewOutboxPublisher(f.pool, stubEncoder{}),
		Clock: &fixedClock{t: t0}, UnitOfWork: postgres.NewUnitOfWork(f.pool)}
	revoked := make(chan error, 1)
	go func() { revoked <- revoke.Execute(ctx, r.ID()) }()
	<-pause.saved

	// E expires its 3 on B and draws 7 over A (5) and B: it writes both rows.
	reserved := make(chan error, 1)
	go func() {
		_, err := f.reserveAt(f.stock, t0.Add(2*time.Minute)).Execute(ctx, sku, mustQty(t, 7), "it-ord-e")
		reserved <- err
	}()
	time.Sleep(500 * time.Millisecond)
	close(pause.resume)

	for name, ch := range map[string]chan error{"revoke": revoked, "reserve": reserved} {
		select {
		case err := <-ch:
			if err != nil && !errors.Is(err, usecases.ErrConcurrentModification) {
				t.Fatalf("%s: %v", name, err)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("%s never returned", name)
		}
	}
	f.assertStockMatchesActive(t)
}
