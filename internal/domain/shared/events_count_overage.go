package shared

import "time"

// CountOverageReconciled: a cycle-count overage was APPROVED and booked as a
// stock unit (ADR 0057). Decision is always APPROVE; StockUnitID is the unit
// the surplus became. The occurrence time is the decision instant.
type CountOverageReconciled struct {
	base
	OverageID   string
	BinID       BinId
	SKU         SKU
	Quantity    Quantity
	Decision    string
	StockUnitID string
}

func NewCountOverageReconciled(decidedAt time.Time, overageID string, binID BinId, sku SKU, qty Quantity, decision, stockUnitID string) CountOverageReconciled {
	return CountOverageReconciled{
		base: newBase("CountOverageReconciled", decidedAt), OverageID: overageID, BinID: binID, SKU: sku, Quantity: qty,
		Decision: decision, StockUnitID: stockUnitID,
	}
}

// CountOverageRejected: a cycle-count overage was REJECTED; nothing was booked
// (ADR 0057). SKU is empty when the count named none. The occurrence time is
// the decision instant.
type CountOverageRejected struct {
	base
	OverageID string
	BinID     BinId
	SKU       SKU
	Quantity  Quantity
	Decision  string
}

func NewCountOverageRejected(decidedAt time.Time, overageID string, binID BinId, sku SKU, qty Quantity, decision string) CountOverageRejected {
	return CountOverageRejected{
		base: newBase("CountOverageRejected", decidedAt), OverageID: overageID, BinID: binID, SKU: sku, Quantity: qty, Decision: decision,
	}
}
