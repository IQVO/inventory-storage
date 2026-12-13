package usecases

import (
	"context"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// StagedDraw draws a stow of received goods from the staged stock ledger
// (ADR 0058). Only the stows that place RECEIVED goods draw: StowStock (loose
// eaches), the first stow of a sealed container and FillTote (a decant). A
// move of stock already in a bin (StowTote, a restow of a container,
// BreakCase, RelocateStock, replenishment) and the transfer stow (its own
// STAGED transfer receipt) never draw. A nil *StagedDraw draws nothing.
type StagedDraw struct {
	Repo ports.StagedStockRepo
	// Metrics counts the overdraw after commit. Optional.
	Metrics ports.StagedStockMetrics
}

// draw takes qty from the (sku, owner) row, locked for this transaction. A
// stow is lenient: it never fails for lack of staged stock; the units it
// could not draw are returned as the overdraw.
func (d *StagedDraw) draw(ctx context.Context, sku shared.SKU, owner shared.OwnerRef, qty shared.Quantity) (int, error) {
	if d == nil || d.Repo == nil {
		return 0, nil
	}
	row, err := d.Repo.Lock(ctx, sku, owner)
	if err != nil {
		return 0, err
	}
	_, overdraw, err := row.Stow(qty.Int())
	if err != nil {
		return 0, err
	}
	return overdraw, d.Repo.Save(ctx, row)
}

// count records an overdraw once the stow committed.
func (d *StagedDraw) count(ctx context.Context, overdraw int) {
	if d == nil || d.Metrics == nil || overdraw == 0 {
		return
	}
	d.Metrics.StowOverdraw(ctx, overdraw)
}
