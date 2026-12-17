package usecases

import (
	"sort"

	"github.com/claudioed/inventory-storage/internal/domain/reservation"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// Every use case that writes more than one stock unit row in one
// transaction writes them in ascending unit id (ADR 0059), so two
// transactions that share rows lock them in the same order and never wait
// on each other in a cycle (40P01).

// allocationsByUnitID is res's allocations in ascending stock unit id.
func allocationsByUnitID(res *reservation.Reservation) []reservation.Allocation {
	allocs := append([]reservation.Allocation(nil), res.Allocations()...)
	sort.SliceStable(allocs, func(i, j int) bool { return allocs[i].StockUnitID < allocs[j].StockUnitID })
	return allocs
}

// unitsByID is units in ascending id (a copy; units is not reordered).
func unitsByID(units []*stock.StockUnit) []*stock.StockUnit {
	sorted := append([]*stock.StockUnit(nil), units...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].ID() < sorted[j].ID() })
	return sorted
}
