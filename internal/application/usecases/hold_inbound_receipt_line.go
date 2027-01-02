package usecases

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// InboundReceiptHoldConsumerName is the processed_events consumer name under
// which HoldInboundReceiptLine claims CloudEvents ids.
const InboundReceiptHoldConsumerName = "inbound-receipt-hold"

// ErrMalformedInboundReceiptHold marks a ReceiptLineHeld that can never be
// booked (no CloudEvents id, no receipt id or line number, empty SKU,
// quantity <= 0, a reason outside QC_PENDING/SUSPECT, an invalid owner). It is
// deterministic: the consumer logs it and commits past the message.
var ErrMalformedInboundReceiptHold = errors.New("malformed inbound receipt hold")

// errReceivingHoldNotWired: a ReceiptLineHeld arrived but no HoldStock is
// wired. A composition error, so it is returned (the consumer retries).
var errReceivingHoldNotWired = errors.New("held stock is not wired: a receiving hold cannot be dropped")

// InboundReceiptHold is one inbound-receiving ReceiptLineHeld occurrence, as
// decoded by the inbound adapter (wire values, not yet validated).
type InboundReceiptHold struct {
	// EventID is the CloudEvents id, the dedupe key.
	EventID   string
	ReceiptID string
	ASNNumber string
	LineNo    int
	SKU       string
	// Quantity is the Good units of THIS hold; each hold is its own fact.
	Quantity int
	// Reason is QC_PENDING or SUSPECT.
	Reason   string
	OwnerRef string
	// Dates is the lot and dates of the held units, when receiving knows them.
	Dates stock.ReceivedDates
}

// HoldInboundReceiptLine books a receiving hold (ADR 0058): Good units of a
// line that receiving declared held after the handover become HELD stock with
// the hold's reason, through the one HoldStock use case (StockHeld through the
// outbox, never usable, settled by a disposition). It books from
// ReceiptLineHeld only, never from the receiving advice's held_qty.
//
// The CloudEvents id claim and HoldStock's save and outbox write run in ONE
// UnitOfWork, so a failure rolls both back and the redelivery is applied in
// full.
type HoldInboundReceiptLine struct {
	// Hold creates the HeldUnit. Required.
	Hold            stockHolder
	ProcessedEvents ports.ProcessedEventRepo
	// UnitOfWork brackets the claim and the hold. Optional.
	UnitOfWork ports.UnitOfWork
	// HeldMetrics adds the held units to inventory.held_units after commit.
	// Optional.
	HeldMetrics ports.HeldStockMetrics
	// Staged is the staged stock ledger (ADR 0058): the hold moves
	// min(quantity, staged) of (sku, owner) into the HeldUnit and raises
	// StagedHoldShortfall for the rest. Optional: nil holds the full quantity
	// (no ledger wired). Events and Clock are required with it.
	Staged ports.StagedStockRepo
	Events ports.EventPublisher
	Clock  ports.Clock
	// ShelfLife reads the held units' date as the receipt read it. Optional.
	ShelfLife ports.ShelfLifeRuleRepo
}

// Execute validates h and books it. It returns an error wrapping
// ErrMalformedInboundReceiptHold for a deterministic problem, and the
// repository error unchanged for a transient one.
func (uc *HoldInboundReceiptLine) Execute(ctx context.Context, h InboundReceiptHold) (BookOutcome, error) {
	source, reason, err := h.validate()
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrMalformedInboundReceiptHold, err)
	}
	if uc.Hold == nil {
		return "", errReceivingHoldNotWired
	}

	outcome := LineDuplicate
	held := 0
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		claimed, err := uc.ProcessedEvents.Claim(ctx, InboundReceiptHoldConsumerName, h.EventID)
		if err != nil || !claimed {
			return err
		}
		outcome = LineHeld
		held, err = uc.hold(ctx, source, reason, h.Dates)
		return err
	})
	if err != nil {
		return "", err
	}
	if outcome == LineHeld && held > 0 && uc.HeldMetrics != nil {
		uc.HeldMetrics.HeldUnits(ctx, string(reason), held)
	}
	return outcome, nil
}

// hold moves what is still staged into the HeldUnit and raises the shortfall
// fact for the rest. It returns the units held.
func (uc *HoldInboundReceiptLine) hold(ctx context.Context, source stock.HeldSource, reason stock.HoldReason, dates stock.ReceivedDates) (int, error) {
	requested := source.Quantity.Int()
	if uc.Staged == nil {
		_, err := uc.Hold.Execute(ctx, source, reason)
		return requested, err
	}
	lotDate, err := receivedLotDate(ctx, uc.ShelfLife, source.SKU, dates)
	if err != nil {
		return 0, err
	}
	row, err := uc.Staged.Lock(ctx, source.SKU, source.OwnerRef)
	if err != nil {
		return 0, err
	}
	moved, shortfall, err := row.HoldLot(requested, lotDate)
	if err != nil {
		return 0, err
	}
	if err := uc.Staged.Save(ctx, row); err != nil {
		return 0, err
	}
	heldUnitID := ""
	if moved > 0 {
		source.Quantity, err = shared.NewPositiveQuantity(moved)
		if err != nil {
			return 0, err
		}
		unit, err := uc.Hold.Execute(ctx, source, reason)
		if err != nil {
			return 0, err
		}
		heldUnitID = unit.ID()
	}
	if shortfall == 0 {
		return moved, nil
	}
	return moved, uc.Events.Publish(ctx, shared.NewStagedHoldShortfall(uc.Clock.Now(), source.SKU, source.OwnerRef, string(reason),
		source.ReceiptID, source.ASNNumber, source.LineNo, requested, moved, shortfall, heldUnitID))
}

// validate checks the wire fields through the domain constructors.
func (h InboundReceiptHold) validate() (stock.HeldSource, stock.HoldReason, error) {
	if h.EventID == "" {
		return stock.HeldSource{}, "", errors.New("empty event id")
	}
	if h.ReceiptID == "" || h.LineNo < 1 {
		return stock.HeldSource{}, "", errors.New("a receiving hold needs its receipt id and line number")
	}
	sku, err := shared.NewSKU(h.SKU)
	if err != nil {
		return stock.HeldSource{}, "", err
	}
	qty, err := shared.NewPositiveQuantity(h.Quantity)
	if err != nil {
		return stock.HeldSource{}, "", err
	}
	if h.Quantity > math.MaxInt32 {
		// held_stock.quantity is INTEGER: such a unit could never be saved.
		return stock.HeldSource{}, "", errors.New("a receiving hold quantity must not exceed 2147483647")
	}
	reason, err := stock.ParseReceivingHoldReason(h.Reason)
	if err != nil {
		return stock.HeldSource{}, "", err
	}
	owner, err := shared.NewOwnerRef(h.OwnerRef)
	if err != nil {
		return stock.HeldSource{}, "", err
	}
	return stock.HeldSource{
		ReceiptID: h.ReceiptID, ASNNumber: h.ASNNumber, LineNo: h.LineNo, SKU: sku, Quantity: qty, OwnerRef: owner,
	}, reason, nil
}
