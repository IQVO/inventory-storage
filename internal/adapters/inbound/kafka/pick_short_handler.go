package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"

	"github.com/claudioed/inventory-storage/internal/adapters/kafka/safeerr"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// typePickShortReported is fulfillment-execution's fact that a pick could not
// be taken in full (its ADR 0080).
const typePickShortReported = "com.warehouse.wes.fulfillment-execution.task.PickShortReported"

// pickShortData is PickShortReported v1 reduced to what booking the pick and
// raising a count need.
type pickShortData struct {
	TaskID   string `json:"task_id"`
	SKU      string `json:"sku"`
	Bin      string `json:"bin"`
	OrderRef string `json:"order_ref"`
	LineNo   *int   `json:"line_no"`
	Picked   *int   `json:"picked_quantity"`
}

// PickShortHandler is the use-case port for short picks (ADR 0067), satisfied
// by *usecases.ApplyPickShort.
type PickShortHandler interface {
	Execute(ctx context.Context, in usecases.PickShort) (usecases.PickShortResult, error)
}

// handlePickShort applies one PickShortReported. A report without a usable bin,
// SKU or picked quantity is poison; anything else is retried.
func (c *TaskCompletedConsumer) handlePickShort(ctx context.Context, e cloudevents.Event) error {
	var data pickShortData
	if err := safeerr.DataAs(e, &data); err != nil {
		return fmt.Errorf("%w: undecodable PickShortReported payload (id %s): %w", errPoison, e.ID(), err)
	}
	if data.Picked == nil {
		return fmt.Errorf("%w: PickShortReported without picked_quantity (id %s)", errPoison, e.ID())
	}
	result, err := c.ShortPick.Execute(ctx, usecases.PickShort{
		EventID: e.ID(), OrderRef: data.OrderRef, LineNo: data.LineNo,
		Bin: data.Bin, SKU: data.SKU, Picked: *data.Picked,
	})
	if err != nil {
		if errors.Is(err, usecases.ErrMalformedPickShort) {
			return fmt.Errorf("%w: %w", errPoison, err)
		}
		return err
	}
	level := slog.LevelInfo
	if result.Unbooked > 0 {
		level = slog.LevelWarn // picked units the ledger still holds
	}
	c.Logger.Log(ctx, level, "short pick handled",
		"id", sanitizeLog(e.ID()), "task_id", sanitizeLog(data.TaskID), "outcome", string(result.Outcome),
		"booked", result.Booked, "unbooked", result.Unbooked)
	return nil
}
