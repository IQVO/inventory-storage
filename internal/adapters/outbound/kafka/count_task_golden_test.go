package kafka_test

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/kafka"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// Golden exact-JSON tests for the count task events (ADR 0063). A change here
// is a wire-contract change: a new .v2 type, never an edit. Key = subject = the
// bin id.
func TestGolden_Integration_CountTaskEvents(t *testing.T) {
	bin := mustBin(t, overageBin)
	for _, tc := range []struct {
		name, file string
		event      shared.DomainEvent
	}{
		{"CountTaskRaised", "count_task_raised.v1.golden.json",
			shared.NewCountTaskRaised(goldenAt, "ct-1", "WH1", bin, mustSKU(t, "SKU-1"), "LOW_AFTER_PICK", goldenAt.Add(1440e9*60), true)},
		{"CountTaskCompleted", "count_task_completed.v1.golden.json",
			shared.NewCountTaskCompleted(goldenAt, "ct-1", bin, "SHORT")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pub := kafka.NewPublisher(&fakeWriter{}, memory.NewReservationRepo())
			pub.NewID = fixedID
			enc := encodeOne(t, pub, tc.event)
			assertGolden(t, enc, overageBin, goldenFile(t, tc.file))
			if enc.Topic != "warehouse.inventory.events" || enc.EventType != "com.warehouse.wms.inventory-storage.count."+tc.name {
				t.Errorf("topic %q type %q", enc.Topic, enc.EventType)
			}
			msgs, err := kafka.NewAnalyticsPublisher(nil, memory.NewReservationRepo(), fixedID).Encode(t.Context(), tc.event)
			if err != nil || len(msgs) != 0 {
				t.Errorf("analytics = %d messages %v, want none", len(msgs), err)
			}
		})
	}
}
