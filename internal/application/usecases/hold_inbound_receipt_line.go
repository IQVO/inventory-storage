package usecases

import (
	"context"
	"errors"
	"fmt"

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
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		claimed, err := uc.ProcessedEvents.Claim(ctx, InboundReceiptHoldConsumerName, h.EventID)
		if err != nil || !claimed {
			return err
		}
		if _, err := uc.Hold.Execute(ctx, source, reason); err != nil {
			return err
		}
		outcome = LineHeld
		return nil
	})
	if err != nil {
		return "", err
	}
	if outcome == LineHeld && uc.HeldMetrics != nil {
		uc.HeldMetrics.HeldUnits(ctx, string(reason), source.Quantity.Int())
	}
	return outcome, nil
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
