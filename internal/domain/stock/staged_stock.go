package stock

import (
	"errors"
	"math"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// StagedStock is the received-but-not-yet-stowed quantity of one SKU for one
// owner (ADR 0058): a Good receipt adds to it, a stow of received goods draws
// from it, and a receiving hold moves what is still staged into held stock.
// The quantity is never negative.
type StagedStock struct {
	sku      shared.SKU
	ownerRef shared.OwnerRef
	quantity int
	// lots are the dated parts of quantity (ADR 0069).
	lots []StagedLot
}

// NewStagedStock is the empty ledger row of (sku, owner). owner may be empty
// (fleet-owned).
func NewStagedStock(sku shared.SKU, owner shared.OwnerRef) *StagedStock {
	return &StagedStock{sku: sku, ownerRef: owner}
}

// RehydrateStagedStock rebuilds a persisted row; a negative quantity is
// corrupt.
func RehydrateStagedStock(sku shared.SKU, owner shared.OwnerRef, quantity int, lots ...StagedLot) (*StagedStock, error) {
	if quantity < 0 {
		return nil, shared.ErrNegativeQuantity
	}
	s := &StagedStock{sku: sku, ownerRef: owner, quantity: quantity}
	for _, l := range lots {
		if l.LotDate.IsZero() || l.Quantity < 1 {
			return nil, errCorruptStagedLot
		}
		s.addLot(l)
	}
	// A release that does not know the lots draws the quantity alone.
	s.trimLots()
	return s, nil
}

func (s *StagedStock) SKU() shared.SKU           { return s.sku }
func (s *StagedStock) OwnerRef() shared.OwnerRef { return s.ownerRef }
func (s *StagedStock) Quantity() int             { return s.quantity }

// ErrStagedQuantityOverflow refuses a receipt that would take a staged total
// past the int64 range (the BIGINT column) instead of wrapping it negative.
var ErrStagedQuantityOverflow = errors.New("staged quantity would overflow")

// Receive stages n more units. A sum that would overflow is refused and
// leaves the total unchanged (the check is written so it cannot wrap).
func (s *StagedStock) Receive(n int) error {
	if n < 1 {
		return shared.ErrZeroQuantity
	}
	if n > math.MaxInt64-s.quantity {
		return ErrStagedQuantityOverflow
	}
	s.quantity += n
	return nil
}

// Stow draws n units for a stow. A stow is lenient: it never fails for lack of
// staged stock. It draws what is staged and returns the rest as overdraw
// (stock stowed without a recorded receipt, e.g. staged before the ledger
// existed).
func (s *StagedStock) Stow(n int) (drawn, overdraw int, err error) {
	drawn, err = s.take(n)
	return drawn, n - drawn, err
}

// Hold moves up to n staged units into a hold. moved is what was still
// staged; shortfall is the rest, already stowed (or never staged), which a
// hold cannot take back.
func (s *StagedStock) Hold(n int) (moved, shortfall int, err error) {
	moved, err = s.take(n)
	return moved, n - moved, err
}

func (s *StagedStock) take(n int) (int, error) {
	if n < 1 {
		return 0, shared.ErrZeroQuantity
	}
	taken := min(n, s.quantity)
	s.quantity -= taken
	s.trimLots()
	return taken, nil
}
