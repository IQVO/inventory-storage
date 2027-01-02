package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// ShelfLifeRuleRepo is the pgxpool-backed ports.ShelfLifeRuleRepo over
// product_shelf_life (migration 0050).
type ShelfLifeRuleRepo struct {
	pool *pgxpool.Pool
}

var _ ports.ShelfLifeRuleRepo = (*ShelfLifeRuleRepo)(nil)

// NewShelfLifeRuleRepo builds the repository.
func NewShelfLifeRuleRepo(pool *pgxpool.Pool) *ShelfLifeRuleRepo {
	return &ShelfLifeRuleRepo{pool: pool}
}

// Find returns the rule of sku.
func (r *ShelfLifeRuleRepo) Find(ctx context.Context, sku shared.SKU) (stock.ShelfLifeRule, bool, error) {
	rule := stock.ShelfLifeRule{SKU: sku}
	var basis string
	err := querierFrom(ctx, r.pool).QueryRow(ctx, `
		SELECT date_basis, total_shelf_life_days, min_days_at_receipt, min_days_at_ship, version
		FROM product_shelf_life WHERE sku = $1
	`, sku.String()).Scan(&basis, &rule.TotalShelfLifeDays, &rule.MinDaysAtReceipt, &rule.MinDaysAtShip, &rule.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return stock.ShelfLifeRule{}, false, nil
	}
	if err != nil {
		return stock.ShelfLifeRule{}, false, err
	}
	rule.Basis = stock.DateBasis(basis)
	return rule, true, nil
}

// SaveIfNewer writes the rule when it is newer than the stored one.
func (r *ShelfLifeRuleRepo) SaveIfNewer(ctx context.Context, rule stock.ShelfLifeRule) (bool, error) {
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO product_shelf_life AS p
			(sku, date_basis, total_shelf_life_days, min_days_at_receipt, min_days_at_ship, version)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (sku) DO UPDATE SET date_basis = EXCLUDED.date_basis,
			total_shelf_life_days = EXCLUDED.total_shelf_life_days,
			min_days_at_receipt = EXCLUDED.min_days_at_receipt,
			min_days_at_ship = EXCLUDED.min_days_at_ship, version = EXCLUDED.version
		WHERE p.version < EXCLUDED.version
	`, rule.SKU.String(), string(rule.Basis), rule.TotalShelfLifeDays, rule.MinDaysAtReceipt, rule.MinDaysAtShip, rule.Version)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}
