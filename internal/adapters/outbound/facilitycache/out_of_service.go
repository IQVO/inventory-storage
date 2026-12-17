package facilitycache

import (
	"context"
	"fmt"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/ports"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

// CloudEvents types of facility-layout's out-of-service period (its ADR
// 0052; this repo's ADR 0060). Both are keyed by locationCode, so they share
// the partition of that location's other events and arrive in order.
const (
	typeLocationSlotTakenOutOfService = "com.warehouse.wms.facility-layout.locationslot.LocationSlotTakenOutOfService"
	typeLocationSlotReturnedToService = "com.warehouse.wms.facility-layout.locationslot.LocationSlotReturnedToService"
)

// serviceData is the payload of both out-of-service facts. reason and
// expectedBackAt are decoded by nobody here: the cache only needs whether a
// period is open, and an unknown reason value must never poison the topic.
type serviceData struct {
	LocationCode string `json:"locationCode"`
	Since        string `json:"since"`
	ReturnedAt   string `json:"returnedAt"`
}

// servicePeriod is one location's out-of-service state in the cache: the
// start of the open period (zero when none is open) and the instant of the
// last return seen. Both are the producer's event times, so a fact older
// than the state already applied changes nothing, whatever order it is
// replayed in.
type servicePeriod struct {
	since      time.Time
	returnedAt time.Time
}

// applyTakenOutOfService opens a period unless a return at or after its
// start was already applied, or a newer period is already open.
func (c *Consumer) applyTakenOutOfService(dataAs func(any) error) error {
	code, since, err := decodeServiceFact(dataAs, typeLocationSlotTakenOutOfService, func(d serviceData) string { return d.Since })
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// A period is recorded only for a slot the cache knows: registration
	// precedes it in the partition, and a fact replayed after a decommission
	// must not leave a retired code refusing stock.
	if _, known := c.slots[code]; !known {
		return nil
	}
	p := c.outOfService[code]
	if !p.returnedAt.IsZero() && !since.After(p.returnedAt) {
		return nil
	}
	if p.since.After(since) {
		return nil
	}
	p.since = since
	c.setServicePeriod(code, p)
	return nil
}

// applyReturnedToService closes the open period unless it started after
// this return (a return of an earlier period replayed late).
func (c *Consumer) applyReturnedToService(dataAs func(any) error) error {
	code, at, err := decodeServiceFact(dataAs, typeLocationSlotReturnedToService, func(d serviceData) string { return d.ReturnedAt })
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.outOfService[code]
	if p.since.After(at) {
		return nil
	}
	if at.After(p.returnedAt) {
		p.returnedAt = at
	}
	p.since = time.Time{}
	c.setServicePeriod(code, p)
	return nil
}

// decodeServiceFact decodes one fact and parses the instant field picks.
// A missing location code or an unparseable instant is an error, so Run
// dead-letters the message instead of guessing.
func decodeServiceFact(dataAs func(any) error, eventType string, field func(serviceData) string) (string, time.Time, error) {
	var data serviceData
	if err := dataAs(&data); err != nil {
		return "", time.Time{}, fmt.Errorf("facilitycache: decode %s: %w", eventType, err)
	}
	if data.LocationCode == "" {
		return "", time.Time{}, fmt.Errorf("facilitycache: %s with empty locationCode", eventType)
	}
	at, err := time.Parse(time.RFC3339Nano, field(data))
	if err != nil {
		return "", time.Time{}, fmt.Errorf("facilitycache: %s instant: %w", eventType, err)
	}
	return data.LocationCode, at, nil
}

// setServicePeriod stores p. The caller holds c.mu.
func (c *Consumer) setServicePeriod(code string, p servicePeriod) {
	if c.outOfService == nil {
		c.outOfService = make(map[string]servicePeriod)
	}
	c.outOfService[code] = p
}

// OutOfService satisfies ports.BinServiceLookup from the local copy. It never
// performs I/O. An unseen or decommissioned bin answers false: in service.
func (c *Consumer) OutOfService(_ context.Context, bin shared.BinId) (bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return !c.outOfService[bin.String()].since.IsZero(), nil
}

// The compiler pins the port the composition root hands this consumer to.
var _ ports.BinServiceLookup = (*Consumer)(nil)
