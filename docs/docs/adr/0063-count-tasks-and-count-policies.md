---
id: 0063-count-tasks-and-count-policies
slug: /adr/0063
title: "0063. Count tasks and per-site count policies"
sidebar_label: "0063. Count tasks"
sidebar_position: 63
description: "ADR 0063: this context owns CountTask and a per-site CountPolicy. A task names a bin to count and never moves stock; the bin's cycle count completes it. Every automatic trigger (low after pick, overage recount, observation, cadence) is off until a site policy turns it on, and needs COUNT_SHORTFALL_MODE=exact."
---

# 0063. Count tasks and per-site count policies

## Status

Accepted (2026-12-26). Builds on
[ADR 0062](./0062-exact-cycle-count-shortfall.md). Short-pick triggers and count work for the floor
(WES, fulfillment-execution) are not part of this decision.

## Context

A bin was counted only when somebody asked for that one bin. Nothing recorded
that a bin should be counted.

## Decision

1. **CountTask** (bin, optional SKU, reason, due instant, blind, `OPEN` or
   `COMPLETED`). At most one `OPEN` task per bin; a second trigger appends
   nothing. Reasons: `MANUAL`, `LOW_AFTER_PICK`, `OVERAGE`, `CADENCE`,
   `OBSERVATION`.
2. A task never moves stock. `POST /bins/{binId}/cycle-counts` completes the
   bin's open task with `MATCH`, `SHORT` or `OVER`, in the count's transaction.
3. **CountPolicy** per site: `lowAfterPickThreshold`, `overageRecount`,
   `observationRecount`, `cadenceIntervalHours`, `dueWithinMinutes`, `blind`.
   All triggers default to off. A policy that turns one on is refused (409
   `count-shortfall-mode-unit`) unless `COUNT_SHORTFALL_MODE=exact`, and no
   trigger fires while the mode is `unit`.
4. `LOW_AFTER_PICK` is evaluated where `BinStockLevelChanged` (reason `PICK`) is
   raised, against the level of one (bin, SKU, owner), in the pick's
   transaction.
5. A surplus raises an `OVERAGE` recount, except when that count completed an
   `OVERAGE` task: an undecided overage does not loop. The overage still needs
   its own decision ([ADR 0057](./0057-cycle-count-overage-reconciliation.md)).
6. `POST /count-observations` compares and reports the differences only.
7. The cadence sweep runs every `COUNT_CADENCE_SWEEP_INTERVAL` (unset or `0`:
   never) and raises at most 500 tasks per site per pass, for occupied bins
   neither counted nor tasked within the interval. Counts are remembered only
   for sites with a cadence, so a newly set cadence finds every such bin due.
8. `CountTaskRaised` and `CountTaskCompleted` go to
   `warehouse.inventory.events`, key and subject the bin id, with no expected
   quantity.

## Consequences

- A site without a policy behaves as before: same responses, same events. A
  manual task is the one thing it can add.
- Three new tables (migration `0046`). A pick at a known site and every cycle
  count read the count tables inside their transaction.
- No MCP tool: the server is at its charter budget of 8 tools.
- Not built: a cancel route and `CountTaskCancelled`, `RECOUNT_NEEDED`
  (added by [ADR 0066](./0066-booking-a-floor-count.md)), the
  `PickShortReported` trigger (added by
  [ADR 0067](./0067-short-pick-count-trigger.md)), velocity classes.
