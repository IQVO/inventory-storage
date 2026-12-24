package usecases

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// unitStore is a StockRepo of copies: only what is saved reaches it, as in
// Postgres.
type unitStore struct {
	ports.StockRepo
	units map[string]stock.StockUnit
}

func (s *unitStore) FindByID(_ context.Context, id string) (*stock.StockUnit, error) {
	u, ok := s.units[id]
	if !ok {
		return nil, ErrStockUnitNotFound
	}
	return &u, nil
}

func (s *unitStore) Save(_ context.Context, u *stock.StockUnit) error {
	s.units[u.ID()] = *u
	return nil
}

type noReservations struct{ ports.ReservationRepo }

func storeWithReservedUnit(t *testing.T) *unitStore {
	t.Helper()
	sku, _ := shared.NewSKU("SKU-1")
	bin, _ := shared.NewBinId("A-1-1")
	u, err := stock.NewStockUnit("su-1", sku, bin, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := u.Reserve(2); err != nil {
		t.Fatal(err)
	}
	return &unitStore{units: map[string]stock.StockUnit{"su-1": *u}}
}

// The expiry snapshot is defensive: every ErrInsufficientUsable that the
// real allocation returns is decided before any unit is changed. This pins
// it with an allocator that refuses AFTER drawing on the unit the expiry
// released: only the expiry (reserved 2 -> 0) is written, not the draw.
func TestReserveScope_RefusalAfterTheDraw_WritesOnlyTheExpiry(t *testing.T) {
	store := storeWithReservedUnit(t)
	uc := &ReserveStock{Stock: store, Reservations: noReservations{}}
	_, err := uc.underDemandLock(context.Background(), "order-1", func(ctx context.Context, r *ReserveStock) (decision, error) {
		unit, err := r.Stock.FindByID(ctx, "su-1")
		if err != nil {
			return decision{}, err
		}
		if err := unit.ReleaseReservation(2); err != nil {
			return decision{}, err
		}
		if err := r.Stock.Save(ctx, unit); err != nil {
			return decision{}, err
		}
		r.scope.expiryDone()
		// the draw, on the very unit the expiry released
		unit, err = r.Stock.FindByID(ctx, "su-1")
		if err != nil {
			return decision{}, err
		}
		if err := unit.Reserve(3); err != nil {
			return decision{}, err
		}
		if err := r.Stock.Save(ctx, unit); err != nil {
			return decision{}, err
		}
		return decision{}, ErrInsufficientUsable
	})
	if !errors.Is(err, ErrInsufficientUsable) {
		t.Fatalf("err = %v, want ErrInsufficientUsable", err)
	}
	got := store.units["su-1"]
	if got.Reserved() != 0 {
		t.Fatalf("reserved = %d after a refusal, want 0 (the expiry only, not the draw)", got.Reserved())
	}
}

type otherStock struct{ ports.StockRepo }
type otherLocations struct{ ports.LocationRepo }
type otherReservations struct{ ports.ReservationRepo }
type otherContainers struct{ ports.ContainerRepo }

// A pick scope opened over one set of repos refuses a second, different
// repo: the held-back rows would otherwise go to whichever asked first.
func TestPickWrites_ADifferentRepo_IsAMismatch(t *testing.T) {
	w := &pickWrites{}
	stockA, stockB := &otherStock{}, &otherStock{}
	locA, locB := &otherLocations{}, &otherLocations{}
	resA, resB := &otherReservations{}, &otherReservations{}
	conA, conB := &otherContainers{}, &otherContainers{}

	st, err := w.stockOver(stockA)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.stockOver(stockA); err != nil {
		t.Fatalf("same stock repo: %v", err)
	}
	if _, err := w.stockOver(st); err != nil {
		t.Fatalf("the scope's own stock buffer: %v", err)
	}
	if _, err := w.stockOver(stockB); !errors.Is(err, ErrPickScopeRepoMismatch) {
		t.Fatalf("other stock repo: err = %v, want ErrPickScopeRepoMismatch", err)
	}

	if _, err := w.binsOver(locA); err != nil {
		t.Fatal(err)
	}
	if _, err := w.binsOver(locB); !errors.Is(err, ErrPickScopeRepoMismatch) {
		t.Fatalf("other location repo: err = %v", err)
	}
	if _, err := w.reservationsOver(resA); err != nil {
		t.Fatal(err)
	}
	if _, err := w.reservationsOver(resB); !errors.Is(err, ErrPickScopeRepoMismatch) {
		t.Fatalf("other reservation repo: err = %v", err)
	}
	if c, err := w.containersOver(nil); err != nil || c != nil {
		t.Fatalf("no container repo: %v %v", c, err)
	}
	if _, err := w.containersOver(conA); err != nil {
		t.Fatal(err)
	}
	if _, err := w.containersOver(conB); !errors.Is(err, ErrPickScopeRepoMismatch) {
		t.Fatalf("other container repo: err = %v", err)
	}
}

// A ConfirmPick wired with another stock repo than the batch it runs in
// fails instead of writing through the batch's repo.
func TestConfirmPick_InABatchWithAnotherRepo_Fails(t *testing.T) {
	ctx, w, _ := enterPickWrites(context.Background())
	if _, err := w.stockOver(&otherStock{}); err != nil {
		t.Fatal(err)
	}
	uc := &ConfirmPick{Stock: &otherStock{}, Reservations: &otherReservations{}, Locations: &otherLocations{}}
	if err := uc.Execute(ctx, "res-1"); !errors.Is(err, ErrPickScopeRepoMismatch) {
		t.Fatalf("err = %v, want ErrPickScopeRepoMismatch", err)
	}
}
