package reservation

import (
	"slices"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// BookPicked takes qty eaches allocated on stockUnitID out of this ACTIVE
// reservation because they were physically picked (ADR 0068): the rest stays
// reserved. Picking the last of them confirms the reservation instead, which
// keeps its quantity and allocations as the record of the pick.
func (r *Reservation) BookPicked(stockUnitID string, qty shared.Quantity) error {
	if r.status != StatusActive {
		return ErrAlreadyResolved
	}
	i := slices.IndexFunc(r.allocations, func(a Allocation) bool { return a.StockUnitID == stockUnitID })
	if i < 0 || qty <= 0 || qty.GreaterThan(r.allocations[i].Quantity) {
		return ErrNotAllocated
	}
	if qty == r.quantity {
		r.status = StatusConfirmed
		return nil
	}
	next := slices.Clone(r.allocations)
	next[i].Quantity -= qty
	if next[i].Quantity == 0 {
		next = slices.Delete(next, i, i+1)
	}
	r.allocations, r.quantity = next, r.quantity-qty
	return nil
}
