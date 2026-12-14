package kafka_test

import (
	"encoding/json"
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/kafka"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// Golden exact-JSON tests for the count-overage events (ADR 0057). A change
// here is a wire-contract change: a new .v2 type, never an edit. Key = subject
// = the bin id, so a count's discrepancy and the decision that settles its
// overage stay ordered on one partition (ADR 0021).

const overageBin = "WH1-STOR-AMB-A01-01-01-A"

func TestGolden_Integration_CountOverageEvents(t *testing.T) {
	sku := mustSKU(t, "SKU-1")
	for _, tc := range []struct {
		name, file string
		event      shared.DomainEvent
	}{
		{"CountOverageReconciled", "count_overage_reconciled.v1.golden.json",
			shared.NewCountOverageReconciled(goldenAt, "co-1", mustBin(t, overageBin), sku, newQty(t, 5), "APPROVE", "su-9a1e0f3c-2b4d-4c6e-8f00-112233445566")},
		{"CountOverageRejected", "count_overage_rejected.v1.golden.json",
			shared.NewCountOverageRejected(goldenAt, "co-1", mustBin(t, overageBin), sku, newQty(t, 5), "REJECT")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pub := kafka.NewPublisher(&fakeWriter{}, memory.NewReservationRepo())
			pub.NewID = fixedID
			enc := encodeOne(t, pub, tc.event)
			assertGolden(t, enc, overageBin, goldenFile(t, tc.file))
			if enc.Topic != "warehouse.inventory.events" || enc.EventType != "com.warehouse.wms.inventory-storage.bin."+tc.name {
				t.Errorf("topic %q type %q", enc.Topic, enc.EventType)
			}
		})
	}
}

// A rejection that names no SKU (the count carried no breakdown and the
// rejection supplies none) omits the sku key rather than sending "".
func TestGolden_CountOverageRejected_OmitsAnEmptySKU(t *testing.T) {
	ev := shared.NewCountOverageRejected(goldenAt, "co-1", mustBin(t, overageBin), "", newQty(t, 5), "REJECT")
	pub := kafka.NewPublisher(&fakeWriter{}, memory.NewReservationRepo())
	var e struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(encodeOne(t, pub, ev).Value, &e); err != nil {
		t.Fatal(err)
	}
	if _, present := e.Data["sku"]; present {
		t.Errorf("sku must be omitted when empty: %v", e.Data)
	}
}

// The events are integration-only: the analytics topic carries no projection of
// them, so the analytics publisher answers no message.
func TestGolden_Analytics_CountOverageEventsAreNotProjected(t *testing.T) {
	sku := mustSKU(t, "SKU-1")
	an := kafka.NewAnalyticsPublisher(nil, memory.NewReservationRepo(), fixedID)
	for _, ev := range []shared.DomainEvent{
		shared.NewCountOverageReconciled(goldenAt, "co-1", mustBin(t, overageBin), sku, newQty(t, 5), "APPROVE", "su-1"),
		shared.NewCountOverageRejected(goldenAt, "co-1", mustBin(t, overageBin), sku, newQty(t, 5), "REJECT"),
	} {
		msgs, err := an.Encode(t.Context(), ev)
		if err != nil || len(msgs) != 0 {
			t.Errorf("%s analytics = %d messages %v, want none", ev.EventName(), len(msgs), err)
		}
	}
}
