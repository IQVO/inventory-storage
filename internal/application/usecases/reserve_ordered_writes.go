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
	return saveUnitsInIDOrder(ctx, s.StockRepo, s.pending)
}

// snapshot is a copy of every held-back unit as it is now: later in-place
// changes (the draw) do not reach it.
func (s *orderedStock) snapshot() map[string]*stock.StockUnit {
	out := make(map[string]*stock.StockUnit, len(s.pending))
	for id, unit := range s.pending {
		c := *unit
		out[id] = &c
	}
	return out
}

func saveUnitsInIDOrder(ctx context.Context, repo ports.StockRepo, units map[string]*stock.StockUnit) error {
	ids := make([]string, 0, len(units))
	for id := range units {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := repo.Save(ctx, units[id]); err != nil {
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
	return saveReservationsInIDOrder(ctx, r.ReservationRepo, r.pending)
}

func saveReservationsInIDOrder(ctx context.Context, repo ports.ReservationRepo, pending []*reservation.Reservation) error {
	sorted := append([]*reservation.Reservation(nil), pending...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].ID() < sorted[j].ID() })
	for _, res := range sorted {
		if err := repo.Save(ctx, res); err != nil {
			return err
		}
	}
	return nil
}

// scopeWrites is the held-back writes of one reservation scope.
type scopeWrites struct {
	units        *orderedStock
	reservations *orderedReservations
	// expiryUnits and expiryReservations are the writes of the lazy expiry
	// alone, copied when it ended (expired reports that it did).
	expiryUnits        map[string]*stock.StockUnit
	expiryReservations []*reservation.Reservation
	expired            bool
}

// expiryDone records the writes of the lazy expiry, before any draw. It is
// nil-safe: a ReserveStock outside a scope records nothing. The copy is
// defensive: every ErrInsufficientUsable the allocation returns today is
// decided before any unit is changed, so the units are still as the expiry
// left them; the copy keeps a refusal decided after a draw from writing the
// draw (pinned by TestReserveScope_RefusalAfterTheDraw_WritesOnlyTheExpiry).
func (w *scopeWrites) expiryDone() {
	if w == nil {
		return
	}
	w.expiryUnits = w.units.snapshot()
	w.expiryReservations = append([]*reservation.Reservation(nil), w.reservations.pending...)
	w.expired = true
}

// flushAll writes every held-back write: the decision succeeded.
func (w *scopeWrites) flushAll(ctx context.Context) error {
	if err := w.units.flush(ctx); err != nil {
		return err
	}
	return w.reservations.flush(ctx)
}

// flushExpiry writes only the lazy expiry: the request was refused, and no
// draw it may have started is written.
func (w *scopeWrites) flushExpiry(ctx context.Context) error {
	if err := saveUnitsInIDOrder(ctx, w.units.StockRepo, w.expiryUnits); err != nil {
		return err
	}
	return saveReservationsInIDOrder(ctx, w.reservations.ReservationRepo, w.expiryReservations)
}

// scoped is uc with its stock and reservation writes held back for one
// reservation scope.
func (uc *ReserveStock) scoped() (*ReserveStock, *scopeWrites) {
	s := *uc
	w := &scopeWrites{units: newOrderedStock(uc.Stock), reservations: &orderedReservations{ReservationRepo: uc.Reservations}}
	s.Stock, s.Reservations, s.scope = w.units, w.reservations, w
	return &s, w
}
