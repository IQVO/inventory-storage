---
id: 0066-booking-a-floor-count
slug: /adr/0066
title: "0066. Booking a floor count"
sidebar_label: "0066. Booking a floor count"
sidebar_position: 66
description: "ADR 0066: a COUNT task's TaskCompleted is booked as the bin's cycle count, unless the bin's level moved since the count task was raised. Off unless COUNT_BOOKING_MODE=on."
---

# 0066. Booking a floor count

## Status

Accepted. Builds on [ADR 0063](./0063-count-tasks-and-count-policies.md).

## Context

wes-work-planning releases count tasks to the floor and fulfillment-execution
publishes what was counted on `TaskCompleted` (`count_ref`,
`counted_quantity`, `from_bin`, `sku`). Nothing booked it. The ledger can move
between raising a task and counting the bin, and a stale count would then write
off or surplus stock that is not missing or extra.

## Decision

1. `COUNT_BOOKING_MODE=off|on` (default `off`). Off leaves COUNT completions
   ignored, as before.
2. A completion is booked by the same cycle count as
   `POST /bins/{binId}/cycle-counts`, which completes the task. The event id is
   claimed in `processed_events` in the same transaction. A task that is
   already closed is left alone.
3. A task records the bin's level version (the sum of its (SKU, owner) level
   versions) when raised. A different version at booking, or none recorded,
   books nothing: the task completes as `RECOUNT_NEEDED` and a new task with the
   same bin, SKU, reason and blindness is raised.
4. A count of a task that names a SKU covers that SKU only. The bin's other
   stock is taken as unchanged: the published quantities stay bin-wide and only
   that SKU's units can be marked `UNLOCATED`.
5. An unknown `count_ref`, a `from_bin` or `sku` that differs from the task's,
   or a missing or out-of-range `counted_quantity` is dead-lettered.

## Consequences

- Migration `0048`: `count_tasks.level_version` and the `RECOUNT_NEEDED`
  outcome. The down migration deletes `RECOUNT_NEEDED` rows.
- `outcome` gains a value in REST responses and `CountTaskCompleted`.
- Turn booking on before fulfillment-execution's `COUNT_TASKS_MODE`: a
  completion consumed while off is not replayed.
- Any level change counts as movement, reservations and revocations included,
  so a busy bin can be recounted more than once.
- A pick that is physically done but not yet completed is still not detected.
- With `COUNT_SHORTFALL_MODE=unit` a booked shortfall marks whole units, as the
  REST cycle count does; use `exact`.
