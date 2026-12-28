---
id: 0067-short-pick-count-trigger
slug: /adr/0067
title: "0067. A short pick raises a count task"
sidebar_label: "0067. Short-pick count trigger"
sidebar_position: 67
description: "ADR 0067: fulfillment-execution's PickShortReported raises a SHORT_PICK count task for the bin and SKU. Off unless the site policy sets shortPickRecount, which needs COUNT_SHORTFALL_MODE=exact."
---

# 0067. A short pick raises a count task

## Status

Accepted. Builds on [ADR 0063](./0063-count-tasks-and-count-policies.md).

## Context

A short pick is the direct sign that a bin does not hold what the ledger says.
fulfillment-execution publishes `PickShortReported` (`bin`, `sku`,
`picked_quantity`, optional `work_unit_id` and others) instead of
`TaskCompleted`. Nothing here consumed it.

## Decision

1. `CountPolicy.shortPickRecount` (default `false`). Like every automatic
   trigger it is refused (409 `count-shortfall-mode-unit`) unless
   `COUNT_SHORTFALL_MODE=exact`, and does not fire in `unit` mode.
2. The TaskCompleted consumer (same topic, group and dead-letter topic) handles
   `PickShortReported` in exact mode. It raises a `SHORT_PICK` task naming the
   bin and SKU, under the policy of the bin's site; the event's `site_id` is not
   used. A bin with an `OPEN` task, an unknown bin and a site without the flag
   raise nothing.
3. The CloudEvents id is claimed in `processed_events` (`pick-short-count`) in
   the transaction that raises the task. A blank `bin` or `sku` is
   dead-lettered.
4. The ledger and the reservation are not touched. No quantity is read.

## Consequences

- Migration `0049`: `count_policies.short_pick_recount`, default `false`.
  `reason` gains `SHORT_PICK` in REST responses and `CountTaskRaised`.
- `PUT /count-policies/{siteId}` replaces the policy: a client that omits the
  field turns it off.
- Reports consumed before the flag is on are not replayed.
- **A count can overstate the shortfall.** A short task never completes, so the
  units the picker did take are still on hand in the ledger and their
  reservation stays `ACTIVE`. Counting the bin then finds them missing too.
  Settle the short pick (put the goods back, or account for them) before the
  count is taken.
- A later change to the bin's level, a revocation included, makes a floor count
  complete as `RECOUNT_NEEDED` ([ADR 0066](./0066-booking-a-floor-count.md)).
