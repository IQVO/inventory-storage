package kafka

import (
	"context"
	"errors"
	"fmt"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"

	"github.com/claudioed/inventory-storage/internal/adapters/kafka/safeerr"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// typePickShortReported is fulfillment-execution's fact that a pick could not
// be taken in full (its ADR 0080).
const typePickShortReported = "com.warehouse.wes.fulfillment-execution.task.PickShortReported"

// pickShortData is PickShortReported v1 reduced to what raising a count needs.
type pickShortData struct {
	TaskID string `json:"task_id"`
	SKU    string `json:"sku"`
	Bin    string `json:"bin"`
}

// PickShortHandler is the use-case port for short picks (ADR 0067), satisfied
// by *usecases.ApplyPickShort.
type PickShortHandler interface {
	Execute(ctx context.Context, in usecases.PickShort) (usecases.PickShortOutcome, error)
}

// handlePickShort applies one PickShortReported. A report without a usable bin
// or SKU is poison; anything else is retried.
func (c *TaskCompletedConsumer) handlePickShort(ctx context.Context, e cloudevents.Event) error {
	var data pickShortData
	if err := safeerr.DataAs(e, &data); err != nil {
		return fmt.Errorf("%w: undecodable PickShortReported payload (id %s): %w", errPoison, e.ID(), err)
	}
	outcome, err := c.ShortPick.Execute(ctx, usecases.PickShort{EventID: e.ID(), Bin: data.Bin, SKU: data.SKU})
	if err != nil {
		if errors.Is(err, usecases.ErrMalformedPickShort) {
			return fmt.Errorf("%w: %w", errPoison, err)
		}
		return err
	}
	c.Logger.InfoContext(ctx, "short pick handled",
		"id", sanitizeLog(e.ID()), "task_id", sanitizeLog(data.TaskID), "outcome", string(outcome))
	return nil
}
