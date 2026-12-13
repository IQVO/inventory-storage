package ports

import (
	"context"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// StagedStockRepo persists the staged stock ledger (ADR 0058), one row per
// (sku, owner).
type StagedStockRepo interface {
	// Lock returns the row of (sku, owner), creating an empty one when none
	// exists, and locks it for the caller's transaction (SELECT ... FOR
	// UPDATE: a transaction-scoped lock, safe behind PgBouncer transaction
	// pooling). A concurrent stow and hold of the same key serialise on it.
	Lock(ctx context.Context, sku shared.SKU, owner shared.OwnerRef) (*stock.StagedStock, error)
	// Save writes the row's quantity in the caller's transaction.
	Save(ctx context.Context, s *stock.StagedStock) error
}

// StagedStockMetrics counts the units a stow placed without staged stock to
// draw from (inventory.staged_stow_overdraw_units). Nil = not instrumented.
type StagedStockMetrics interface {
	StowOverdraw(ctx context.Context, units int)
}
