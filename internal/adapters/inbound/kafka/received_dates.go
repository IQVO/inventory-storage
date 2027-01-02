package kafka

import (
	"context"
	"strings"

	"github.com/claudioed/inventory-storage/internal/domain/stock"
)

// receivedDatesData is the optional goods lot and dates of a receipt line or
// hold (inbound-receiving ADR 0031).
type receivedDatesData struct {
	Lot            string `json:"lot"`
	Expiry         string `json:"expiry"`
	BestBefore     string `json:"best_before"`
	ProductionDate string `json:"production_date"`
}

func (d receivedDatesData) dates() stock.ReceivedDates {
	return stock.ReceivedDates{Lot: d.Lot, Expiry: d.Expiry, BestBefore: d.BestBefore, ProductionDate: d.ProductionDate}
}

// warnUnusableDates says which goods-date fields are dropped; the quantity is
// booked all the same. The text itself is not logged.
func (c *InboundReceiptConsumer) warnUnusableDates(ctx context.Context, id string, dates stock.ReceivedDates) {
	if fields := dates.Unusable(); len(fields) > 0 {
		c.Logger.WarnContext(ctx, "inbound-receiving goods lot or date is unusable; booked without it",
			"id", sanitizeLog(id), "fields", strings.Join(fields, ","))
	}
}
