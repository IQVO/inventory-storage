---
id: 0065-lot-and-expiry-survive-stow-relocation-and-case-break
slug: /adr/0065
title: "0065. A case's lot and expiry survive stow, relocation and case break"
sidebar_label: "0065. Lot and expiry survive moves"
sidebar_position: 65
description: "ADR 0065: the stock unit of a sealed case takes the lot and expiry date of the case's label, a case break and a relocation keep them, and units merge only when both are equal. Label text that is not a lot or a date is left out, reported and never refuses the work. A relocation creates one unit per lot and date and raises one StockRelocated."
---

# 0065. A case's lot and expiry survive stow, relocation and case break

## Status

Accepted (2026-12-27). Builds on
[ADR 0064](./0064-stock-is-kept-per-lot-and-expiry.md),
[ADR 0045](./0045-container-lpn-sealed-cases-breakcase-owner-segregated-stock.md)
and [ADR 0039](./0039-intra-site-relocation-stockrelocated-cloudevents.md).

## Context

A stock unit can carry a LotDate (ADR 0064) and nothing wrote one. The case's
label is the only source of a lot and a date in this context: the `Container`
keeps both as text, and nothing ever checked that the expiry is a date.

Three operations make one unit from another, or put eaches on a unit that is
already there: the stow of a sealed case, `BreakCase` and `RelocateStock`. Each
of them lost the lot and date.

## Decision

1. **The first stow of a case gives its unit the lot and date of the label.** A
   later stow of the same case keeps the unit's own.
2. **An undated unit falls back to its container.** A case stowed by an earlier
   release has a unit without a lot or date beside a container that has them. The
   next stow of that case records them on the unit, and a case break gives them
   to the loose eaches. A unit that has either a lot or a date is not undated and
   keeps exactly what it has.
3. **Lot and expiry are read separately, and neither refuses the work.** A bad
   date does not cost the lot, nor a bad lot the date. What stock cannot take is
   left out, warned about with the license plate and the part (never the text)
   and counted in `inventory.container_lot_date_unusable`, once the operation
   has committed. Refusing would leave a real case on the dock, and no command
   corrects a container's label text.
4. **A broken case merges only into equal stock:** the same SKU, owner, lot and
   date, in the loose bin and in no container. Two cases of one SKU with two
   dates give two loose units.
5. **A relocation creates one unit per lot and date moved.** Units are drawn by
   ascending id, as before, and the new units stand in the order the draw first
   meets their lot and date. The ids are minted after the draw is known and
   before anything changes, so a refused move still changes nothing.
6. **The relocation record names every new unit.** `destinationStockUnitId` stays
   and is the first new unit. Each leg gains an optional `destinationStockUnitId`,
   in REST, in the `get_relocation` tool and in the stored `legs` JSON. A leg
   stored without one reads as the relocation's. There is no migration.
7. **One move raises exactly one `StockRelocated`, with the total.**
   pick-face-replenishment closes a request on the one event that carries its id.
8. **A relocation and a case break never touch stock inside a tote.** Both
   matched a tote's unit, because it is loose stock too: a broken case was added
   to a tote standing in the loose bin, and a relocation took eaches out of a
   tote. A tote's stock moves with the tote
   ([ADR 0054](./0054-tote-container-stock-per-container-container-aware-allocation.md)).

## Consequences

- Undated stock behaves as before: it is one group, so one new unit, and undated
  cases still merge into undated loose stock.
- A bin holds more units than before, one per lot and date. Levels do not change:
  `BinStockLevelChanged` still sums all of them.
- A dated case does not merge into loose stock that has no date, although the
  goods may be the same.
- **A move that only a tote can cover is now refused** with `insufficient-usable`.
  For a completed RELOCATE or REPLENISH task that means the dead-letter topic,
  where it used to take the eaches out of the tote on paper. Moving a named
  container from a completed task is still open (ADR 0054, "Not in this change").
- **Release condition.** This release records dates, so it must not run beside a
  release older than migration `0047` (ADR 0064): such a pod splits a dated unit
  without its date. Roll `0047` out everywhere first. A pod that has `0047` but
  not this change still stows undated cases, which decision 2 repairs, and still
  drops or merges dates in a case break and a relocation until it is gone.

### Limits

- A sealed case that nobody moves or breaks stays undated on its unit. Before any
  selection by date, a one-time backfill must run the same reader over those
  cases.
- Loose stows, tote fills, approved count overages and transfer stows still
  record no lot and no date.
- Nothing is selected, reserved or refused by date. A relocation may move the
  later date first.

## Alternatives considered

1. **Backfill `stock_units` from `containers` in SQL.** Rejected: SQL would need
   its own copy of the lot rules and of day `00`, one bad text would fail the
   migration and so every pod's start, and pods of the previous release would go
   on stowing undated units after it ran. The fallback is needed in any case.
2. **Refuse a stow whose label text is not a date.** Rejected, see decision 3.
3. **One relocation, and one event, per date.** Rejected: a second event with the
   same `source_ref` breaks the closing of a replenishment request.
4. **Refuse a relocation that meets two dates.** Rejected: it blocks the refill of
   a pick face over a fact nothing uses yet.
