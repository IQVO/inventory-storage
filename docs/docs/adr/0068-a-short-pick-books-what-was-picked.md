---
id: 0068-a-short-pick-books-what-was-picked
slug: /adr/0068
title: "0068. A short pick books the units picked"
sidebar_label: "0068. Short pick books what was picked"
sidebar_position: 68
description: "ADR 0068: PickShortReported removes the picked eaches from the ledger and leaves the rest of the reservation ACTIVE, before any recount is raised."
---

# 0068. A short pick books the units picked

## Status

Accepted. Builds on [ADR 0067](./0067-short-pick-count-trigger.md) and
supersedes its decision 4.

## Context

A short task never completes, so the eaches the picker did take stayed on hand
under an `ACTIVE` reservation. A recount of the bin found them missing too, and
`shortPickRecount` could not be turned on safely.

## Decision

1. Consuming `PickShortReported` books `picked_quantity` eaches: they leave the
   stock unit and the bin, and `StockPicked` and `BinStockLevelChanged` (PICK)
   are raised. This runs in both shortfall modes; it is not a count trigger.
2. The reservations are the `ACTIVE`, not timed-out ones of `order_ref` and the
   SKU, of `line_no` where one carries it (else the line-less ones), holding
   stock in the reported bin.
3. The unpicked rest stays reserved and the reservation stays `ACTIVE` with the
   smaller quantity. Recovery stays manual, as fulfillment-execution's ADR 0080
   leaves it. Picking everything reserved confirms the reservation.
4. Nothing is booked when a matching reservation also holds another bin: the
   report has one quantity for the task. A sealed case is booked whole or not at
   all. `UNLOCATED` and held units are not drawn.
5. The booking, the event-id claim and the count task commit together, booking
   first, so the task records the level the booking left (ADR 0066).

## Consequences

- Eaches reported picked but not booked are logged at WARN (`unbooked`). A
  count of that bin can still overstate by them. This happens with no
  `order_ref`, a bin or SKU the order did not reserve, a line reserved over
  several bins, a partly picked sealed case, or a reservation already resolved
  or timed out.
- Manual recovery changes: revoking releases only the unpicked rest. Goods
  already picked and then put back must be stowed again. Confirming the
  reservation books the rest, as does a later `TaskCompleted` for the line.
- Reports consumed before this change, or skipped in `unit` mode, are not
  replayed.
- No schema, REST or published payload change. `StockPicked` can now carry less
  than was first reserved, and `ReservationRevoked` or `ReservationExpired`
  releases only the rest.
