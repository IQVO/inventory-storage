package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
	"github.com/claudioed/inventory-storage/internal/domain/reservation"
)

// FindActiveByStockUnit returns the ACTIVE reservations with an allocation on
// stockUnitID, newest first (ADR 0062).
func (r *ReservationRepo) FindActiveByStockUnit(ctx context.Context, stockUnitID string) ([]*reservation.Reservation, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT res.id FROM reservations res
		JOIN reservation_allocations a ON a.reservation_id = res.id
		WHERE a.stock_unit_id = $1 AND res.status = $2
		ORDER BY res.created_at DESC, res.id COLLATE "C" DESC
	`, stockUnitID, string(reservation.StatusActive))
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	out := make([]*reservation.Reservation, 0, len(ids))
	for _, id := range ids {
		res, err := r.FindByID(ctx, id)
		if err != nil {
			return nil, err
		}
		if res != nil {
			out = append(out, res)
		}
	}
	return out, nil
}

// SaveAllocations replaces res's allocation rows. Save only upserts, so a
// share moved away from a stock unit entirely would otherwise stay behind. The
// row version is checked and advanced first, so a lost race writes nothing.
func (r *ReservationRepo) SaveAllocations(ctx context.Context, res *reservation.Reservation) error {
	tx, commit, rollback, err := beginOrJoin(ctx, r.pool)
	if err != nil {
		return err
	}
	defer func() { _ = rollback(ctx) }()

	tag, err := tx.Exec(ctx, `UPDATE reservations SET version = version + 1, quantity = $3, status = $4 WHERE id = $1 AND version = $2`,
		res.ID(), res.Version(), res.Quantity().Int(), string(res.Status()))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return usecases.ErrConcurrentModification
	}
	if _, err := tx.Exec(ctx, `DELETE FROM reservation_allocations WHERE reservation_id = $1`, res.ID()); err != nil {
		return err
	}
	for _, alloc := range res.Allocations() {
		if _, err := tx.Exec(ctx, `
			INSERT INTO reservation_allocations (reservation_id, stock_unit_id, quantity, bin_id, container_lpn)
			VALUES ($1, $2, $3, NULLIF($4, ''), NULLIF($5, ''))
		`, res.ID(), alloc.StockUnitID, alloc.Quantity.Int(), alloc.BinID.String(), alloc.ContainerLPN); err != nil {
			return err
		}
	}
	return commit(ctx)
}
