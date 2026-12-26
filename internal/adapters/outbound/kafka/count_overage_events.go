package kafka

import "github.com/claudioed/inventory-storage/internal/domain/shared"

// The two count-overage events (v1, ADR 0057), on `bin` like the cycle-count
// facts the Bin aggregate raises (DiscrepancyDetected):
// com.warehouse.wms.inventory-storage.bin.<Event>. Key = subject = bin id, so
// the discrepancy a count raised and the decision that settles its overage stay
// on one partition, in order (ADR 0021). They go to the integration topic only:
// no analytics projection folds them. The level change an approval causes is
// already carried by BinStockLevelChanged (reason COUNT).

type countOverageReconciledData struct {
	OverageID   string `json:"overage_id"`
	BinID       string `json:"bin_id"`
	SKU         string `json:"sku"`
	Quantity    int    `json:"quantity"`
	Decision    string `json:"decision"`
	StockUnitID string `json:"stock_unit_id"`
}

type countOverageRejectedData struct {
	OverageID string `json:"overage_id"`
	BinID     string `json:"bin_id"`
	// SKU is omitted when the count named none and the rejection supplied none.
	SKU      string `json:"sku,omitempty"`
	Quantity int    `json:"quantity"`
	Decision string `json:"decision"`
}

// encodeCountOverageEvent is a link of the encoder chain: it maps a
// count-overage event onto its wire data payload, Kafka key and entity
// segment; any other event is outside this publisher's contract (nil data, nil
// error).
func encodeCountOverageEvent(event shared.DomainEvent) (data any, key, entity string, err error) {
	switch e := event.(type) {
	case shared.CountOverageReconciled:
		return countOverageReconciledData{
			OverageID: e.OverageID, BinID: e.BinID.String(), SKU: e.SKU.String(), Quantity: e.Quantity.Int(),
			Decision: e.Decision, StockUnitID: e.StockUnitID,
		}, e.BinID.String(), binEntity, nil
	case shared.CountOverageRejected:
		return countOverageRejectedData{
			OverageID: e.OverageID, BinID: e.BinID.String(), SKU: e.SKU.String(), Quantity: e.Quantity.Int(), Decision: e.Decision,
		}, e.BinID.String(), binEntity, nil
	}
	return encodeCountTaskEvent(event)
}
