package ports

import (
	"context"

	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// CountOverageRepo persists CountOverage aggregates (ADR 0057): the surplus a
// cycle count found, awaiting a human decision. An overage is never a stock
// unit, so no StockRepo read can see it.
type CountOverageRepo interface {
	// Save inserts a new overage, or updates an existing one version-guarded
	// (ADR 0019): a stale version fails with usecases.ErrConcurrentModification.
	Save(ctx context.Context, o *stock.CountOverage) error
	// FindByID returns nil, nil for an unknown id.
	FindByID(ctx context.Context, id string) (*stock.CountOverage, error)
	// List returns the overages matching q, oldest first, in (detected_at, id)
	// order, strictly after q.After.
	List(ctx context.Context, q stock.OverageQuery) ([]*stock.CountOverage, error)
	// NextID mints the id of a new overage.
	NextID(ctx context.Context) (string, error)
	// NextCountID mints the id that links the overages of one cycle count.
	NextCountID(ctx context.Context) (string, error)
}
