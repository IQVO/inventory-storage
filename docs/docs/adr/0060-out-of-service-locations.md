---
id: 0060-out-of-service-locations
slug: /adr/0060
title: "0060. A location facility-layout takes out of service takes no new stock"
sidebar_label: "0060. Out-of-service locations"
sidebar_position: 60
description: "ADR 0060: the facility cache consumes facility-layout's LocationSlotTakenOutOfService and LocationSlotReturnedToService (facility-layout ADR 0052), ordered by the producer's instants. While a bin is out of service every REST write that puts stock into it (loose stow, container stow, case break, tote fill and stow, transfer stow, relocation destination) is refused with 409 location-out-of-service, RETRYABLE. Stock already in the bin stays booked, reservable, pickable and movable out; a completed RELOCATE or REPLENISH task is still booked; cycle counts are unaffected."
---

# 0060. A location facility-layout takes out of service takes no new stock

## Status

Accepted (2026-12-14). Extends [ADR 0013](/docs/adr/0013-location-classification-via-facility-events) (the event-fed
facility cache) and follows the guard shape of [ADR 0054](/docs/adr/0054)
(no loose stock in `AutomatedStorage`). Replay classes:
[ADR 0053](/docs/adr/0053-idempotency-replay-classes). Producer side: facility-layout ADR 0052.

## Context

facility-layout can now take a coded location out of service for a while (a
damaged rack beam, a spill being cleaned, an inspection) and return it later.
It publishes two facts on `warehouse.facility.events`, keyed by
`locationCode`:

- `com.warehouse.wms.facility-layout.locationslot.LocationSlotTakenOutOfService`
  `{locationCode, reason (REPAIR|CLEANING|DAMAGE|INSPECTION|OTHER), since, expectedBackAt?}`
- `com.warehouse.wms.facility-layout.locationslot.LocationSlotReturnedToService`
  `{locationCode, reason, outOfServiceSince?, returnedAt}`

Decommissioning (one-way) stays `LocationSlotDecommissioned`; retiring an
out-of-service location emits no return.

Until now this service ignored both facts: the facility cache reacted only to
registration, the handling-unit declaration and decommission
(`facilitycache/consumer_apply.go`), and the REST client read the
classification only (`facilitylayout/client.go`). A stow, a transfer stow or a
relocation into a closed location was booked as if it were open.

This service never picks a target location itself: every write that puts stock
into a bin names the bin (the REST caller, or the TaskCompleted fact of a move
the floor already made). Reservations draw from stock, not from a choice of
location, and cycle counts read a bin as it is.

## Decision

1. **The cache records the open period.** The facility cache applies both
   facts into a per-location state of `since` (the open period's start, zero
   when none) and the last `returnedAt` seen. Facts are ordered by these
   producer instants, not by arrival: a period whose start is not after the
   last return is ignored, an older period never replaces a newer one, and a
   return clears only a period that started at or before it. A redelivered or
   replayed fact therefore re-applies harmlessly, and the replay at boot ends in
   the producer's state. `reason` and `expectedBackAt` are not read. A fact
   without `locationCode` or with an unparseable instant is dead-lettered. A
   decommission evicts the bin, its open period included. A period is
   recorded only for a slot the cache knows (registration precedes it in the
   partition), so a taken fact replayed after a decommission records nothing.
2. **A port answers the question.** `ports.BinServiceLookup.OutOfService(bin)`
   is served by the facility cache in `LOCATION_LOOKUP_MODE=kafka`. In `http`
   mode every bin answers in service (fail open, as an unknown classification
   does under ADR 0013); an unseen bin is in service too.
3. **Stock into an out-of-service bin is refused.** `StowStock`'s placement
   check (so the loose stow, the container stow, the case break and the tote
   fill), the tote stow, the destination of a REST relocation and each leg of a
   transfer stow return `ErrLocationOutOfService`: `409`
   `location-out-of-service`, class `RETRYABLE` because the location returns
   and the same request then succeeds. Nothing is written. The tote stow
   checks the destination once per placement, before its contents, so an
   empty tote is refused as a full one is.
4. **Stock already in the bin is untouched.** It is still physically there, so
   it stays booked, usable, reservable and pickable, and it can be moved out.
   The code has no blocked-location or location-hold concept, and a stock hold
   (ADR 0052) is a decision on units, not on a location, so none is invented.
5. **A completed move is still booked.** A TaskCompleted RELOCATE or REPLENISH
   reports a move the floor already made; refusing it would leave stock that is
   in the bin out of the ledger, so that wiring keeps no out-of-service rule.
6. **Cycle counts are unaffected.** Counting a closed location is how its
   contents are checked.

## Consequences

- No new event, table, migration or environment variable. The REST surface
  gains one problem type on the stow, transfer stow, relocation, container
  stow, case break, tote fill and tote stow operations.
- facility-layout may drop `x-no-consumer-reason` from both messages once this
  is merged (a follow-up there).
- The out-of-service state lives in memory and is rebuilt by the boot replay,
  like every other fact of the cache.
- A slot facility-layout stored `UnderMaintenance` before it recorded periods
  never had a `LocationSlotTakenOutOfService` published, and
  `LocationSlotRegistered` carries no status. This service therefore treats
  such a slot as in service and takes stock into it until facility-layout
  returns it (that return, without `outOfServiceSince`, is then a no-op here).
  Closing the gap belongs to facility-layout: publish a taken fact for each
  legacy `UnderMaintenance` slot.

## Rejected alternatives

- **Hold the stock in an out-of-service bin.** A hold makes units unusable
  until a disposition; a closed beam does not change what the units are, and
  the return would have to release holds nobody asked for.
- **Refuse the TaskCompleted move too.** It would dead-letter a fact of a move
  already made, as ADR 0054 does for loose stock in `AutomatedStorage`; there
  the move breaks a rule of the bin's kind, here only a temporary state.
- **Order by local arrival.** Both facts share the location's partition, so
  arrival is ordered today, but a replay, a republish or a producer resync must
  not reopen a period that ended; the producer's instants decide.
