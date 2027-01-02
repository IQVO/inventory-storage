package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// The lots of a staged_stock row (migration 0050). Every caller holds the row
// lock of Lock, so the delete and inserts of a save race no other writer.

func (r *StagedStockRepo) lots(ctx context.Context, sku shared.SKU, owner shared.OwnerRef) ([]stock.StagedLot, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT lot, COALESCE(to_char(expires_on, 'YYYY-MM-DD'), ''), quantity
		FROM staged_stock_lots WHERE sku = $1 AND owner_ref = $2
	`, sku.String(), owner.String())
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (stock.StagedLot, error) {
		var lot, expiresOn string
		var quantity int
		if err := row.Scan(&lot, &expiresOn, &quantity); err != nil {
			return stock.StagedLot{}, err
		}
		lotDate, err := stock.NewLotDate(lot, expiresOn)
		return stock.StagedLot{LotDate: lotDate, Quantity: quantity}, err
	})
}

func (r *StagedStockRepo) saveLots(ctx context.Context, s *stock.StagedStock) error {
	q := querierFrom(ctx, r.pool)
	if _, err := q.Exec(ctx, `DELETE FROM staged_stock_lots WHERE sku = $1 AND owner_ref = $2`,
		s.SKU().String(), s.OwnerRef().String()); err != nil {
		return err
	}
	for _, l := range s.Lots() {
		if _, err := q.Exec(ctx, `
			INSERT INTO staged_stock_lots (sku, owner_ref, lot, expires_on, quantity)
			VALUES ($1, $2, $3, NULLIF($4, '')::date, $5)
		`, s.SKU().String(), s.OwnerRef().String(), l.LotDate.Lot(), l.LotDate.ExpiresOn(), l.Quantity); err != nil {
			return err
		}
	}
	return nil
}
