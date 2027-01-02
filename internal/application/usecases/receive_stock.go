package usecases

import (
	"context"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// StagedReceipt is the result of a receive: goods acknowledged into the
// building but not yet assigned to a bin. The staged quantity is kept per
// (sku, owner) in the staged stock ledger (ADR 0058); it becomes a StockUnit
// at StowStock, when item-scan + location-scan place it.
type StagedReceipt struct {
	SKU        shared.SKU
	Quantity   shared.Quantity
	ReceivedAt time.Time
}

// ReceiveStock acknowledges inbound goods for a SKU, staged awaiting stow.
type ReceiveStock struct {
	Events ports.EventPublisher
	Clock  ports.Clock
	// UnitOfWork brackets Publish atomically (ADR 0017). Optional: a nil
	// value means "no transactional backing", matching the in-memory /
	// log-publisher dev configuration.
	UnitOfWork ports.UnitOfWork
	// Staged is the staged stock ledger (ADR 0058): the received units are
	// added to (sku, owner) in the same transaction as StockReceived.
	// Optional: nil stages nothing.
	Staged ports.StagedStockRepo
}

// Execute receives fleet-owned goods (the REST receipt).
func (uc *ReceiveStock) Execute(ctx context.Context, sku shared.SKU, qty shared.Quantity) (StagedReceipt, error) {
	return uc.ExecuteFor(ctx, sku, "", qty)
}

// ExecuteFor receives goods of owner (empty = fleet-owned).
func (uc *ReceiveStock) ExecuteFor(ctx context.Context, sku shared.SKU, owner shared.OwnerRef, qty shared.Quantity) (StagedReceipt, error) {
	return uc.ExecuteDated(ctx, sku, owner, qty, stock.LotDate{})
}

// ExecuteDated is ExecuteFor for goods whose lot or date is known: the staged
// stock ledger keeps them apart (ADR 0069). StockReceived is unchanged.
func (uc *ReceiveStock) ExecuteDated(ctx context.Context, sku shared.SKU, owner shared.OwnerRef, qty shared.Quantity, lotDate stock.LotDate) (StagedReceipt, error) {
	if sku == "" {
		return StagedReceipt{}, shared.ErrEmptySKU
	}
	if qty.Int() <= 0 {
		return StagedReceipt{}, shared.ErrZeroQuantity
	}

	now := uc.Clock.Now()
	err := atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		if err := uc.stage(ctx, sku, owner, qty, lotDate); err != nil {
			return err
		}
		return uc.Events.Publish(ctx, shared.NewStockReceived(now, sku, qty))
	})
	if err != nil {
		return StagedReceipt{}, err
	}

	return StagedReceipt{SKU: sku, Quantity: qty, ReceivedAt: now}, nil
}

// stage adds qty to the (sku, owner) row, locked for this transaction.
func (uc *ReceiveStock) stage(ctx context.Context, sku shared.SKU, owner shared.OwnerRef, qty shared.Quantity, lotDate stock.LotDate) error {
	if uc.Staged == nil {
		return nil
	}
	row, err := uc.Staged.Lock(ctx, sku, owner)
	if err != nil {
		return err
	}
	if err := row.ReceiveDated(qty.Int(), lotDate); err != nil {
		return err
	}
	return uc.Staged.Save(ctx, row)
}
