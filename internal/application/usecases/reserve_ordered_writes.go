package usecases

import (
	"context"
	"sort"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// orderedStock holds back every stock unit save of a reservation scope and
// writes them at the end in ascending unit id (ADR 0059 lock order). The
// lazy expiry's releases and the draw's decrements of one request therefore
// take their row locks in the same global order as every other request's,
// so two requests of different demands never wait on each other's rows in a
// cycle. A unit saved twice (released, then drawn on) is written once with
// both changes. Reads return the held-back copy, so the draw sees what the
// expiry released.
type orderedStock struct {
	ports.StockRepo
	pending map[string]*stock.StockUnit
}

func newOrderedStock(inner ports.StockRepo) *orderedStock {
	return &orderedStock{StockRepo: inner, pending: make(map[string]*stock.StockUnit)}
}

func (s *orderedStock) Save(_ context.Context, unit *stock.StockUnit) error {
	s.pending[unit.ID()] = unit
	return nil
}

func (s *orderedStock) FindByID(ctx context.Context, id string) (*stock.StockUnit, error) {
	if unit, ok := s.pending[id]; ok {
		return unit, nil
	}
	return s.StockRepo.FindByID(ctx, id)
}

func (s *orderedStock) FindBySKU(ctx context.Context, sku shared.SKU) ([]*stock.StockUnit, error) {
	return s.overlay(s.StockRepo.FindBySKU(ctx, sku))
}

func (s *orderedStock) FindByBin(ctx context.Context, bin shared.BinId) ([]*stock.StockUnit, error) {
	return s.overlay(s.StockRepo.FindByBin(ctx, bin))
}

func (s *orderedStock) FindBySKUAtSite(ctx context.Context, sku shared.SKU, site shared.SiteID) ([]*stock.StockUnit, error) {
	return s.overlay(s.StockRepo.FindBySKUAtSite(ctx, sku, site))
}

func (s *orderedStock) overlay(units []*stock.StockUnit, err error) ([]*stock.StockUnit, error) {
	for i, unit := range units {
		if held, ok := s.pending[unit.ID()]; ok {
			units[i] = held
		}
	}
	return units, err
}

// flush writes the held-back units in ascending id.
func (s *orderedStock) flush(ctx context.Context) error {
	ids := make([]string, 0, len(s.pending))
	for id := range s.pending {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := s.StockRepo.Save(ctx, s.pending[id]); err != nil {
			return err
		}
	}
	return nil
}

// orderedReservations holds back the reservation saves of the scope (the
// lazily expired ones and the new one) until the stock rows are written, so
// a reservation row is never locked before a stock row: the order revoke and
// confirm-pick use.
type orderedReservations struct {
	ports.ReservationRepo
	pending []*reservation.Reservation
}

func (r *orderedReservations) Save(_ context.Context, res *reservation.Reservation) error {
	r.pending = append(r.pending, res)
	return nil
}

func (r *orderedReservations) flush(ctx context.Context) error {
	sort.SliceStable(r.pending, func(i, j int) bool { return r.pending[i].ID() < r.pending[j].ID() })
	for _, res := range r.pending {
		if err := r.ReservationRepo.Save(ctx, res); err != nil {
			return err
		}
	}
	return nil
}

// scoped is uc with its stock and reservation writes held back for one
// reservation scope; flush writes them in the ADR 0059 order.
func (uc *ReserveStock) scoped() (*ReserveStock, func(ctx context.Context) error) {
	s := *uc
	units := newOrderedStock(uc.Stock)
	reservations := &orderedReservations{ReservationRepo: uc.Reservations}
	s.Stock, s.Reservations = units, reservations
	return &s, func(ctx context.Context) error {
		if err := units.flush(ctx); err != nil {
			return err
		}
		return reservations.flush(ctx)
	}
}
