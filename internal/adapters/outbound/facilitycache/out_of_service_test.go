package facilitycache

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
)

const (
	takenOutOfService  = "com.warehouse.wms.facility-layout.locationslot.LocationSlotTakenOutOfService"
	returnedToService  = "com.warehouse.wms.facility-layout.locationslot.LocationSlotReturnedToService"
	outOfServiceBinKey = "WH1-STOR-AMB-A07-03-02-B"
)

// serviceEvent builds one CloudEvents 1.0 out-of-service fact as
// facility-layout publishes it (apis/asyncapi.yaml, ADR 0052 over there).
func serviceEvent(t *testing.T, eventType, id string, data map[string]any) []byte {
	t.Helper()
	data["locationCode"] = outOfServiceBinKey
	name := eventType[len("com.warehouse.wms.facility-layout.locationslot."):]
	raw, err := json.Marshal(map[string]any{
		"specversion": "1.0", "id": id,
		"source": "/warehouse/facility-layout", "type": eventType, "subject": outOfServiceBinKey, "time": "2026-12-13T10:00:00Z",
		"datacontenttype": "application/json", "dataschema": "urn:warehouse:facility-layout:events:" + name + ":v1", "data": data,
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func taken(t *testing.T, since string) []byte {
	t.Helper()
	return serviceEvent(t, takenOutOfService, uuid.NewString(), map[string]any{"reason": "DAMAGE", "since": since})
}

func returned(t *testing.T, since, at string) []byte {
	t.Helper()
	data := map[string]any{"reason": "DAMAGE", "returnedAt": at}
	if since != "" {
		data["outOfServiceSince"] = since
	}
	return serviceEvent(t, returnedToService, uuid.NewString(), data)
}

func applyAll(t *testing.T, c *Consumer, events ...[]byte) {
	t.Helper()
	for _, e := range events {
		if err := c.apply(e); err != nil {
			t.Fatalf("apply: %v", err)
		}
	}
}

func assertOutOfService(t *testing.T, c *Consumer, want bool) {
	t.Helper()
	got, err := c.OutOfService(context.Background(), outOfServiceBinKey)
	if err != nil {
		t.Fatalf("OutOfService: %v", err)
	}
	if got != want {
		t.Fatalf("OutOfService = %v, want %v", got, want)
	}
}

func TestAnUnseenLocationIsInService(t *testing.T) {
	assertOutOfService(t, registeredConsumer(t), false)
}

func TestTakenOutOfServiceMarksTheLocation(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c, taken(t, "2026-12-13T10:00:00Z"))
	assertOutOfService(t, c, true)
}

func TestReturnedToServiceClearsTheLocation(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c, taken(t, "2026-12-13T10:00:00Z"), returned(t, "2026-12-13T10:00:00Z", "2026-12-14T08:30:00Z"))
	assertOutOfService(t, c, false)
}

func TestAReturnWithoutAKnownStartClearsTheLocation(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c, taken(t, "2026-12-13T10:00:00Z"), returned(t, "", "2026-12-14T08:30:00Z"))
	assertOutOfService(t, c, false)
}

func TestARedeliveredFactReappliesHarmlessly(t *testing.T) {
	c := registeredConsumer(t)
	same := serviceEvent(t, takenOutOfService, "evt-1", map[string]any{"reason": "REPAIR", "since": "2026-12-13T10:00:00Z"})
	applyAll(t, c, same, same)
	assertOutOfService(t, c, true)
	back := serviceEvent(t, returnedToService, "evt-2", map[string]any{"reason": "REPAIR", "returnedAt": "2026-12-14T08:30:00Z"})
	applyAll(t, c, back, back, same)
	assertOutOfService(t, c, false)
}

func TestAReplayOfSeveralPeriodsEndsInTheLastState(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c,
		taken(t, "2026-12-01T10:00:00Z"), returned(t, "2026-12-01T10:00:00Z", "2026-12-02T10:00:00Z"),
		taken(t, "2026-12-13T10:00:00Z"))
	assertOutOfService(t, c, true)
}

func TestAnOlderReturnDoesNotClearANewerPeriod(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c, taken(t, "2026-12-13T10:00:00Z"), returned(t, "2026-12-01T10:00:00Z", "2026-12-02T10:00:00Z"))
	assertOutOfService(t, c, true)
}

func TestAReturnAtTheSameInstantAsTheStartClearsIt(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c, taken(t, "2026-12-13T10:00:00Z"), returned(t, "", "2026-12-13T10:00:00Z"))
	assertOutOfService(t, c, false)
}

func TestAnOlderPeriodArrivingAfterItsReturnStaysEnded(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c, returned(t, "2026-12-13T10:00:00Z", "2026-12-14T08:30:00Z"), taken(t, "2026-12-13T10:00:00Z"))
	assertOutOfService(t, c, false)
}

func TestAPeriodStartingAfterTheLastReturnMarksTheLocation(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c, returned(t, "", "2026-12-14T08:30:00Z"), taken(t, "2026-12-14T08:30:01Z"))
	assertOutOfService(t, c, true)
}

func TestDecommissionEvictsTheOutOfServiceMark(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c, taken(t, "2026-12-13T10:00:00Z"), slotEvent(t, decommissioned, outOfServiceBinKey, ""))
	assertOutOfService(t, c, false)
}

func TestAnOutOfServiceFactWithoutItsRequiredFieldsIsRefused(t *testing.T) {
	cases := map[string][]byte{
		"taken without since":    serviceEvent(t, takenOutOfService, "e1", map[string]any{"reason": "DAMAGE"}),
		"taken with a bad since": serviceEvent(t, takenOutOfService, "e2", map[string]any{"reason": "DAMAGE", "since": "yesterday"}),
		"return without at":      serviceEvent(t, returnedToService, "e3", map[string]any{"reason": "DAMAGE"}),
	}
	noCode := serviceEvent(t, takenOutOfService, "e4", map[string]any{"reason": "DAMAGE", "since": "2026-12-13T10:00:00Z"})
	var env map[string]any
	_ = json.Unmarshal(noCode, &env)
	env["data"].(map[string]any)["locationCode"] = ""
	cases["taken without a code"], _ = json.Marshal(env)
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			c := registeredConsumer(t)
			if err := c.apply(raw); err == nil {
				t.Fatal("apply accepted it, want an error (dead-letter)")
			}
			assertOutOfService(t, c, false)
		})
	}
}

func TestAPeriodStartingAtTheInstantOfTheLastReturnStaysInService(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c, returned(t, "", "2026-12-14T08:30:00Z"), taken(t, "2026-12-14T08:30:00Z"))
	assertOutOfService(t, c, false)
}

func TestAnOlderStartDoesNotMoveTheOpenPeriodBack(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c,
		taken(t, "2026-12-13T10:00:00Z"),
		taken(t, "2026-12-01T10:00:00Z"),
		returned(t, "2026-12-01T10:00:00Z", "2026-12-02T10:00:00Z"))
	assertOutOfService(t, c, true)
}

func TestALateOlderReturnKeepsTheNewestReturn(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c,
		taken(t, "2026-12-13T10:00:00Z"),
		returned(t, "2026-12-13T10:00:00Z", "2026-12-14T08:30:00Z"),
		returned(t, "2026-12-01T10:00:00Z", "2026-12-02T10:00:00Z"),
		taken(t, "2026-12-13T10:00:00Z"))
	assertOutOfService(t, c, false)
}

// registeredConsumer is a cache that already knows the slot: facility-layout
// registers a slot before any fact about its service (same partition).
func registeredConsumer(t *testing.T) *Consumer {
	t.Helper()
	c := newTestConsumer(nil, nil)
	applyAll(t, c, slotEvent(t, registered, outOfServiceBinKey, ""))
	return c
}

func TestATakenFactForAnUnknownSlotRecordsNoPeriod(t *testing.T) {
	c := newTestConsumer(nil, nil)
	applyAll(t, c, taken(t, "2026-12-13T10:00:00Z"))
	assertOutOfService(t, c, false)
}

// A republished taken fact replayed after the slot's decommission must not
// leave a retired code refusing stock forever.
func TestATakenFactAfterTheDecommissionRecordsNoPeriod(t *testing.T) {
	c := registeredConsumer(t)
	applyAll(t, c,
		taken(t, "2026-12-13T10:00:00Z"),
		slotEvent(t, decommissioned, outOfServiceBinKey, ""),
		taken(t, "2026-12-14T10:00:00Z"))
	assertOutOfService(t, c, false)
	if attrs, _ := c.GetSlotAttributes(context.Background(), outOfServiceBinKey); attrs.Known {
		t.Fatal("the decommissioned slot came back")
	}
}
