package usecases

import (
	"context"
	"errors"
	"reflect"
	"sort"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/container"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// ErrPickScopeRepoMismatch reports a pick scope asked to write through a
// different repo than the one it already holds back writes for: the batch
// and the confirm-pick it calls must be wired with the same repos, or the
// held-back rows would go to whichever asked first.
var ErrPickScopeRepoMismatch = errors.New("usecases: pick scope wired with two different repos")

// pickWrites holds back the bin, stock unit, reservation and container saves
// of one pick confirmation scope (one ConfirmPick, or a whole
// ConfirmPicksForOrder batch) and writes them at the end in the ADR 0059
// order: bin rows, then stock unit rows, then reservation rows, then
// container rows, each in ascending id. A row two reservations of the batch
// share is written once, with both changes; reads of the scope see the
// held-back copies. Event publishes are not held back: they only insert
// outbox rows.
type pickWrites struct {
	stock        *orderedStock
	bins         *orderedBins
	reservations *orderedReservations
	containers   *orderedContainers
}

type pickWritesKey struct{}

// Each xOver returns the scope's buffer over repo. repo must be the repo
// the buffer was opened over (or the buffer itself, for a use case already
// writing through the scope); any other repo is ErrPickScopeRepoMismatch.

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

// sameRepo reports whether a and b are the same repo value. Values of a
// type that cannot be compared are taken as the same.
func sameRepo(a, b any) bool {
	if reflect.TypeOf(a) != reflect.TypeOf(b) {
		return false
	}
	if a == nil || !reflect.TypeOf(a).Comparable() {
		return true
	}
	return a == b
}

func (w *pickWrites) stockOver(repo ports.StockRepo) (ports.StockRepo, error) {
	if w.stock == nil {
		w.stock = newOrderedStock(repo)
	} else if !sameRepo(w.stock.StockRepo, repo) && !sameRepo(ports.StockRepo(w.stock), repo) {
		return nil, ErrPickScopeRepoMismatch
	}
	return w.stock, nil
}

func (w *pickWrites) binsOver(repo ports.LocationRepo) (ports.LocationRepo, error) {
	if w.bins == nil {
		w.bins = &orderedBins{LocationRepo: repo, pending: make(map[shared.BinId]*location.Bin)}
	} else if !sameRepo(w.bins.LocationRepo, repo) && !sameRepo(ports.LocationRepo(w.bins), repo) {
		return nil, ErrPickScopeRepoMismatch
	}
	return w.bins, nil
}

func (w *pickWrites) reservationsOver(repo ports.ReservationRepo) (ports.ReservationRepo, error) {
	if w.reservations == nil {
		w.reservations = &orderedReservations{ReservationRepo: repo}
	} else if !sameRepo(w.reservations.ReservationRepo, repo) && !sameRepo(ports.ReservationRepo(w.reservations), repo) {
		return nil, ErrPickScopeRepoMismatch
	}
	return w.reservations, nil
}

// containersOver keeps a nil repo nil (containers not wired).
func (w *pickWrites) containersOver(repo ports.ContainerRepo) (ports.ContainerRepo, error) {
	if repo == nil {
		return nil, nil
	}
	if w.containers == nil {
		w.containers = &orderedContainers{ContainerRepo: repo, pending: make(map[string]*container.Container)}
	} else if !sameRepo(w.containers.ContainerRepo, repo) && !sameRepo(ports.ContainerRepo(w.containers), repo) {
		return nil, ErrPickScopeRepoMismatch
	}
	return w.containers, nil
}

// flush writes the held-back rows: bins, stock units, reservations,
// containers.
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
		if err := w.reservations.flush(ctx); err != nil {
			return err
		}
	}
	if w.containers != nil {
		return w.containers.flush(ctx)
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

// orderedContainers holds back container saves and writes them in
// ascending LPN, after the reservations: the order StowContainer's restow
// and BreakCase use (bins, stock, then the container).
type orderedContainers struct {
	ports.ContainerRepo
	pending map[string]*container.Container
}

func (c *orderedContainers) Save(_ context.Context, ct *container.Container) error {
	c.pending[ct.LPN()] = ct
	return nil
}

func (c *orderedContainers) FindByLPN(ctx context.Context, lpn string) (*container.Container, error) {
	if ct, ok := c.pending[lpn]; ok {
		return ct, nil
	}
	return c.ContainerRepo.FindByLPN(ctx, lpn)
}

func (c *orderedContainers) FindByStockUnitID(ctx context.Context, stockUnitID string) (*container.Container, error) {
	ct, err := c.ContainerRepo.FindByStockUnitID(ctx, stockUnitID)
	if ct == nil || err != nil {
		return ct, err
	}
	if held, ok := c.pending[ct.LPN()]; ok {
		return held, nil
	}
	return ct, nil
}

func (c *orderedContainers) flush(ctx context.Context) error {
	lpns := make([]string, 0, len(c.pending))
	for lpn := range c.pending {
		lpns = append(lpns, lpn)
	}
	sort.Strings(lpns)
	for _, lpn := range lpns {
		if err := c.ContainerRepo.Save(ctx, c.pending[lpn]); err != nil {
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
func (uc *ConfirmPick) over(w *pickWrites) (*ConfirmPick, error) {
	s := *uc
	var err error
	if s.Stock, err = w.stockOver(uc.Stock); err != nil {
		return nil, err
	}
	if s.Locations, err = w.binsOver(uc.Locations); err != nil {
		return nil, err
	}
	if s.Reservations, err = w.reservationsOver(uc.Reservations); err != nil {
		return nil, err
	}
	if s.Containers, err = w.containersOver(uc.Containers); err != nil {
		return nil, err
	}
	return &s, nil
}
