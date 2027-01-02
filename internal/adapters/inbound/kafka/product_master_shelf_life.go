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

// typeProductShelfLifeDeclared feeds the local shelf-life rules (ADR 0069).
const typeProductShelfLifeDeclared = "com.warehouse.wms.product-master.product.ProductShelfLifeDeclared"

// productShelfLifeDeclaredData is ProductShelfLifeDeclared v1: the full rule.
type productShelfLifeDeclaredData struct {
	SKU                string `json:"sku"`
	DateBasis          string `json:"date_basis"`
	TotalShelfLifeDays int    `json:"total_shelf_life_days"`
	MinDaysAtReceipt   int    `json:"min_days_at_receipt"`
	MinDaysAtShip      int    `json:"min_days_at_ship"`
	Version            int64  `json:"version"`
}

// ShelfLifeRuleApplier is the use-case port for shelf-life rules, satisfied by
// *usecases.ApplyShelfLifeRule.
type ShelfLifeRuleApplier interface {
	Execute(ctx context.Context, u usecases.ShelfLifeUpdate) (usecases.ApplyOutcome, error)
}

func (c *ProductMasterConsumer) handleShelfLife(ctx context.Context, msg kafkago.Message, e event.Event) error {
	if c.ShelfLife == nil {
		return nil
	}
	var data productShelfLifeDeclaredData
	if err := safeerr.DataAs(e, &data); err != nil {
		consumespan.Skipped(ctx)
		c.Logger.WarnContext(ctx, "skipping product-master ProductShelfLifeDeclared with undecodable payload",
			"id", sanitizeLog(e.ID()), "partition", msg.Partition, "offset", msg.Offset, "error", sanitizeErr(err))
		return nil
	}
	outcome, err := c.ShelfLife.Execute(ctx, usecases.ShelfLifeUpdate{
		EventID: e.ID(), SKU: data.SKU, DateBasis: data.DateBasis, TotalShelfLifeDays: data.TotalShelfLifeDays,
		MinDaysAtReceipt: data.MinDaysAtReceipt, MinDaysAtShip: data.MinDaysAtShip, Version: data.Version,
	})
	if errors.Is(err, usecases.ErrMalformedShelfLifeRule) {
		consumespan.Skipped(ctx)
		c.Logger.WarnContext(ctx, "skipping invalid product-master shelf-life rule",
			"id", sanitizeLog(e.ID()), "sku", sanitizeLog(data.SKU), "version", data.Version, "error", sanitizeErr(err))
		return nil
	}
	if err != nil {
		return err
	}
	c.Logger.InfoContext(ctx, "product-master shelf-life rule handled",
		"id", sanitizeLog(e.ID()), "sku", sanitizeLog(data.SKU), "version", data.Version, "outcome", sanitizeLog(string(outcome)))
	return nil
}
