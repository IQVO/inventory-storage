package kafka

import (
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// The count task events (v1, ADR 0063): com.warehouse.wms.inventory-storage.
// count.<Event>. Key = subject = bin id, so a task's life stays on one
// partition, in order, with the next task of the same bin (ADR 0021). No event
// carries an expected quantity. Integration topic only.

// countEntity is the `<entity>` segment of the count task events.
const countEntity = "count"

type countTaskRaisedData struct {
	CountTaskID string `json:"count_task_id"`
	SiteCode    string `json:"site_code"`
	Bin         string `json:"bin"`
	// SKU is omitted when the whole bin is to be counted.
	SKU    string    `json:"sku,omitempty"`
	Reason string    `json:"reason"`
	DueAt  time.Time `json:"due_at"`
	Blind  bool      `json:"blind"`
}

type countTaskCompletedData struct {
	CountTaskID string `json:"count_task_id"`
	Bin         string `json:"bin"`
	Outcome     string `json:"outcome"`
}

// encodeCountTaskEvent maps a count task event onto its wire data payload,
// Kafka key and entity segment; any other event is outside this publisher's
// contract (nil data, nil error).
func encodeCountTaskEvent(event shared.DomainEvent) (data any, key, entity string, err error) {
	switch e := event.(type) {
	case shared.CountTaskRaised:
		return countTaskRaisedData{
			CountTaskID: e.CountTaskID, SiteCode: e.SiteID.String(), Bin: e.BinID.String(), SKU: e.SKU.String(),
			Reason: e.Reason, DueAt: e.DueAt.UTC(), Blind: e.Blind,
		}, e.BinID.String(), countEntity, nil
	case shared.CountTaskCompleted:
		return countTaskCompletedData{CountTaskID: e.CountTaskID, Bin: e.BinID.String(), Outcome: e.Outcome},
			e.BinID.String(), countEntity, nil
	}
	return nil, "", "", nil
}
