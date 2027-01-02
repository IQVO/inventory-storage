package kafka

import (
	"context"
	"errors"

	"github.com/cloudevents/sdk-go/v2/event"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/inventory-storage/internal/adapters/kafka/consumespan"
	"github.com/claudioed/inventory-storage/internal/adapters/kafka/safeerr"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// typeReceiptLineHeld is the receiving hold (ADR 0058, inbound-receiving ADR
// 0029): Good units of a line, already handed over, declared held.
const typeReceiptLineHeld = "com.warehouse.wms.inbound-receiving.receipt.ReceiptLineHeld"

// errReceivingHoldNotWired: a ReceiptLineHeld arrived on a consumer with no
// holder. Returned, never committed past: a hold must not be dropped.
var errReceivingHoldNotWired = errors.New("inbound-receiving ReceiptLineHeld arrived but no holder is wired")

// InboundReceiptHolder is the use-case port for ReceiptLineHeld, satisfied by
// *usecases.HoldInboundReceiptLine.
type InboundReceiptHolder interface {
	Execute(ctx context.Context, h usecases.InboundReceiptHold) (usecases.BookOutcome, error)
}

// receiptLineHeldData is inbound-receiving's ReceiptLineHeld v1 payload.
// held_at is not needed: StockHeld is stamped by this service's clock.
// Unknown fields are ignored.
type receiptLineHeldData struct {
	ReceiptID string `json:"receipt_id"`
	ASNNumber string `json:"asn_number"`
	LineNo    int    `json:"line_no"`
	SKU       string `json:"sku"`
	Quantity  int    `json:"quantity"`
	Reason    string `json:"reason"`
	OwnerRef  string `json:"owner_ref"`
	receivedDatesData
}

// handleHold books one ReceiptLineHeld as held stock.
func (c *InboundReceiptConsumer) handleHold(ctx context.Context, msg kafkago.Message, e event.Event) error {
	if c.Hold == nil {
		return errReceivingHoldNotWired
	}
	var data receiptLineHeldData
	if err := safeerr.DataAs(e, &data); err != nil {
		consumespan.Skipped(ctx)
		c.Logger.WarnContext(ctx, "skipping inbound-receiving ReceiptLineHeld with undecodable payload",
			"id", sanitizeLog(e.ID()), "partition", msg.Partition, "offset", msg.Offset, "error", sanitizeErr(err))
		return nil
	}
	c.warnUnusableDates(ctx, e.ID(), data.dates())
	outcome, err := c.Hold.Execute(ctx, usecases.InboundReceiptHold{
		EventID: e.ID(), ReceiptID: data.ReceiptID, ASNNumber: data.ASNNumber, LineNo: data.LineNo,
		SKU: data.SKU, Quantity: data.Quantity, Reason: data.Reason, OwnerRef: data.OwnerRef,
		Dates: data.dates(),
	})
	if err != nil {
		if errors.Is(err, usecases.ErrMalformedInboundReceiptHold) {
			consumespan.Skipped(ctx)
			c.Logger.WarnContext(ctx, "skipping invalid inbound-receiving receipt hold",
				"id", sanitizeLog(e.ID()), "receipt_id", sanitizeLog(data.ReceiptID), "sku", sanitizeLog(data.SKU),
				"quantity", data.Quantity, "reason", sanitizeLog(data.Reason), "error", sanitizeErr(err))
			return nil
		}
		return err
	}
	c.Logger.InfoContext(ctx, "inbound-receiving receipt hold handled",
		"id", sanitizeLog(e.ID()), "receipt_id", sanitizeLog(data.ReceiptID), "line_no", data.LineNo,
		"quantity", data.Quantity, "reason", sanitizeLog(data.Reason), "outcome", sanitizeLog(string(outcome)))
	return nil
}
