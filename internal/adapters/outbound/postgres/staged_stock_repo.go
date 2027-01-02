package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// StagedStockRepo is the pgxpool-backed ports.StagedStockRepo over
// staged_stock (migration 0045).
type StagedStockRepo struct {
	pool *pgxpool.Pool
}

var _ ports.StagedStockRepo = (*StagedStockRepo)(nil)

func NewStagedStockRepo(pool *pgxpool.Pool) *StagedStockRepo { return &StagedStockRepo{pool: pool} }

// Lock creates the empty row if it is missing (a concurrent creator makes the
// insert a no-op) and then reads it FOR UPDATE, so the row lock is held until
// the caller's transaction ends. Called outside a transaction the lock is
// released at once; every use case calls it inside its UnitOfWork.
func (r *StagedStockRepo) Lock(ctx context.Context, sku shared.SKU, owner shared.OwnerRef) (*stock.StagedStock, error) {
	q := querierFrom(ctx, r.pool)
	if _, err := q.Exec(ctx, `
		INSERT INTO staged_stock (sku, owner_ref) VALUES ($1, $2)
		ON CONFLICT (sku, owner_ref) DO NOTHING
	`, sku.String(), owner.String()); err != nil {
		return nil, err
	}
	var quantity int
	if err := q.QueryRow(ctx,
		`SELECT quantity FROM staged_stock WHERE sku = $1 AND owner_ref = $2 FOR UPDATE`,
		sku.String(), owner.String()).Scan(&quantity); err != nil {
		return nil, err
	}
	lots, err := r.lots(ctx, sku, owner)
	if err != nil {
		return nil, err
	}
	return stock.RehydrateStagedStock(sku, owner, quantity, lots...)
}

// Save writes the quantity of a row Lock returned.
func (r *StagedStockRepo) Save(ctx context.Context, s *stock.StagedStock) error {
	if _, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO staged_stock (sku, owner_ref, quantity) VALUES ($1, $2, $3)
		ON CONFLICT (sku, owner_ref) DO UPDATE SET quantity = EXCLUDED.quantity, updated_at = now()
	`, s.SKU().String(), s.OwnerRef().String(), s.Quantity()); err != nil {
		return err
	}
	return r.saveLots(ctx, s)
}
