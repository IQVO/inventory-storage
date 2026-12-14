package usecases

import (
	"context"
	"sort"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// pickWrites holds back the bin, stock unit and reservation saves of one
// pick confirmation scope (one ConfirmPick, or a whole ConfirmPicksForOrder
// batch) and writes them at the end in the ADR 0059 order: bin rows in
// ascending id, then stock unit rows in ascending id, then reservation rows
// in ascending id. A unit (or bin) two reservations of the batch share is
// written once, with both changes; reads of the scope see the held-back
// copies. Event publishes are not held back: they only insert outbox rows.
type pickWrites struct {
	stock        *orderedStock
	bins         *orderedBins
	reservations *orderedReservations
}

type pickWritesKey struct{}

// pickWritesFrom returns the pick scope ctx is in, if any.
func pickWritesFrom(ctx context.Context) (*pickWrites, bool) {
	w, ok := ctx.Value(pickWritesKey{}).(*pickWrites)
	return w, ok
}

// enterPickWrites returns ctx inside a pick scope: the one it is already in
// (own false), or a new one (own true), whose writes the caller flushes.
func enterPickWrites(ctx context.Context) (context.Context, *pickWrites, bool) {
	if w, ok := pickWritesFrom(ctx); ok {
		return ctx, w, false
	}
	w := &pickWrites{}
	return context.WithValue(ctx, pickWritesKey{}, w), w, true
}

func (w *pickWrites) stockOver(repo ports.StockRepo) ports.StockRepo {
	if w.stock == nil {
		w.stock = newOrderedStock(repo)
	}
	return w.stock
}

func (w *pickWrites) binsOver(repo ports.LocationRepo) ports.LocationRepo {
	if w.bins == nil {
		w.bins = &orderedBins{LocationRepo: repo, pending: make(map[shared.BinId]*location.Bin)}
	}
	return w.bins
}

func (w *pickWrites) reservationsOver(repo ports.ReservationRepo) ports.ReservationRepo {
	if w.reservations == nil {
		w.reservations = &orderedReservations{ReservationRepo: repo}
	}
	return w.reservations
}

// flush writes the held-back rows: bins, stock units, reservations.
func (w *pickWrites) flush(ctx context.Context) error {
	if w.bins != nil {
		if err := w.bins.flush(ctx); err != nil {
			return err
		}
	}
	if w.stock != nil {
		if err := w.stock.flush(ctx); err != nil {
			return err
		}
	}
	if w.reservations != nil {
		return w.reservations.flush(ctx)
	}
	return nil
}

// orderedBins holds back bin saves and writes them in ascending bin id.
type orderedBins struct {
	ports.LocationRepo
	pending map[shared.BinId]*location.Bin
}

func (b *orderedBins) Save(_ context.Context, bin *location.Bin) error {
	b.pending[bin.ID()] = bin
	return nil
}

func (b *orderedBins) FindByID(ctx context.Context, id shared.BinId) (*location.Bin, error) {
	if bin, ok := b.pending[id]; ok {
		return bin, nil
	}
	return b.LocationRepo.FindByID(ctx, id)
}

func (b *orderedBins) flush(ctx context.Context) error {
	ids := make([]shared.BinId, 0, len(b.pending))
	for id := range b.pending {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if err := b.LocationRepo.Save(ctx, b.pending[id]); err != nil {
			return err
		}
	}
	return nil
}

// FindByID returns a held-back reservation before the repo's copy.
func (r *orderedReservations) FindByID(ctx context.Context, id string) (*reservation.Reservation, error) {
	for i := len(r.pending) - 1; i >= 0; i-- {
		if r.pending[i].ID() == id {
			return r.pending[i], nil
		}
	}
	return r.ReservationRepo.FindByID(ctx, id)
}

// over is uc writing through the pick scope w.
func (uc *ConfirmPick) over(w *pickWrites) *ConfirmPick {
	s := *uc
	s.Stock = w.stockOver(uc.Stock)
	s.Locations = w.binsOver(uc.Locations)
	s.Reservations = w.reservationsOver(uc.Reservations)
	return &s
}
