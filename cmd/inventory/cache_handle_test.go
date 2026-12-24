package main

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/facilitycache"
	"github.com/claudioed/inventory-storage/internal/application/ports"
)

// In kafka mode the one facility cache answers every lookup the use cases
// read. A handle that answered one of them from a no-op double would fail
// open in production (every bin known-nothing, in service) with every other
// test green.
func TestTheKafkaHandleAnswersEveryLookupFromTheFacilityCache(t *testing.T) {
	consumer := &facilitycache.Consumer{}
	runDone := make(chan struct{})
	h := cacheHandle(consumer, runDone)
	if h.lookup != ports.LocationClassificationLookup(consumer) {
		t.Error("the classification lookup is not the facility cache")
	}
	if h.handlingUnits != ports.BinHandlingUnitLookup(consumer) {
		t.Error("the handling-unit lookup is not the facility cache")
	}
	if h.locationTypes != ports.BinLocationTypeLookup(consumer) {
		t.Error("the location-type lookup is not the facility cache")
	}
	if h.services != ports.BinServiceLookup(consumer) {
		t.Error("the out-of-service lookup is not the facility cache (ADR 0060)")
	}
	if h.runDone != runDone || h.close == nil {
		t.Error("the handle must carry the consumer loop's done channel and close the cache")
	}
}
