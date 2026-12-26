---
id: 0062-exact-cycle-count-shortfall
slug: /adr/0062
title: "0062. A cycle count shortfall can remove exactly the missing quantity"
sidebar_label: "0062. Exact count shortfall"
sidebar_position: 62
description: "ADR 0062: a cycle count shortfall marked every stock unit it touched wholly UNLOCATED, so one missing each in a unit of 50 wrote off 50. COUNT_SHORTFALL_MODE=exact (default unit, unchanged) splits the last touched unit and marks only the missing quantity; usable eaches are taken before reserved ones, and the reservation of a lost reserved each follows it."
---

# 0062. A cycle count shortfall can remove exactly the missing quantity

## Status

Accepted (2026-12-26). Amends the shortfall rule of
[ADR 0057](/docs/adr/0057-cycle-count-overage-reconciliation)'s counterpart path
in `RunCycleCount`. Count tasks and automatic count triggers are not part of
this decision.

## Context

`RunCycleCount` marked every stock unit a shortfall touched wholly
`UNLOCATED`: a unit of 50 counted as 49 left 0 usable. `ItemUnlocated` carried
`quantity: 1` while the ledger removed 50. Automatic count triggers would
multiply the error, so the rule is corrected first.

## Decision

1. `COUNT_SHORTFALL_MODE` selects the rule: `unit` (default) is the behaviour
   above; `exact` removes exactly `system - counted` eaches. Any other value is
   refused at boot. Chart value: `config.countShortfallMode`.
2. In `exact` mode the eaches are taken, over the bin's located units in their
   stored order, from: usable loose eaches; then reserved loose eaches; then
   sealed cases.
3. A unit taken whole is marked `UNLOCATED` as before. A loose unit taken in
   part is split: it keeps the located eaches, and a new `UNLOCATED` unit (same
   SKU, bin, site, owner; in no container) holds the missing ones.
4. A sealed case is never split
   ([ADR 0045](/docs/adr/0045-container-lpn-sealed-cases-breakcase-owner-segregated-stock)):
   a shortfall that reaches one marks the whole case.
5. When reserved eaches are missing, the allocations of the ACTIVE
   reservations on that unit move to the new unit, newest reservation first, so
   the oldest demand keeps located stock. Reservation quantity and status do not
   change. If the reserved quantity is not covered by ACTIVE reservations the
   count fails and nothing is written.

## Consequences

- `ItemUnlocated` keeps its shape and its `quantity` (the missing eaches). In
  `exact` mode, after a split, `stock_unit_id` names the new unit, which no
  earlier event introduced.
- A reservation can hold two allocations where it held one, visible on
  `GET /reservations`; the moved one carries no `containerId`.
- Revoke, expiry and confirm-pick work on a moved allocation. A pick confirmed
  against lost eaches is still accepted, as it is for a wholly unlocated unit
  today; this decision does not change that.
- No migration: the split is a new `stock_units` row and rewritten
  `reservation_allocations` rows.
- No new event, topic, route or problem type.
