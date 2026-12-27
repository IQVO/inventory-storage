---
id: 0064-stock-is-kept-per-lot-and-expiry
slug: /adr/0064
title: "0064. Stock is kept per lot and expiry"
sidebar_label: "0064. Stock per lot and expiry"
sidebar_position: 64
description: "ADR 0064: a stock unit can carry a LotDate, an optional lot and an optional calendar expiry date. Units may merge only when SKU, owner, lot and date are all equal. The date is a fact about the goods and changes no reservation by itself. Undated stock behaves exactly as before."
---

# 0064. Stock is kept per lot and expiry

## Status

Accepted (2026-12-26). Builds on
[ADR 0045](./0045-container-lpn-sealed-cases-breakcase-owner-segregated-stock.md)
and [ADR 0062](./0062-exact-cycle-count-shortfall.md).

## Context

A sealed case keeps the lot and expiry its label carried, as text on the
`Container`. The stock ledger does not: a stock unit has a SKU, an owner, a bin
and a quantity, so once goods are loose nobody can say which of them expire
first.

ADR 0045 says the loose units of a broken case inherit `lot` and `expiry`. **The
code does not do that.** `BreakCase` adds the eaches to any loose unit of the
same SKU and owner in the bin, and the lot and date are lost.

In this context "expiry" already names a reservation's timeout.

## Decision

1. **LotDate** is a value object of the stock domain: an optional `lot` (at most
   20 characters, no control characters) and an optional `expiresOn`, a calendar
   date with no time and no zone. The zero value is undated stock. In code,
   columns and payloads the goods' date is `expiresOn` / `expires_on`, never
   "expiry".
2. The date is written `YYYY-MM-DD`. Day `00` is read as the last day of the
   month, because a GS1 label may leave the day out. inbound-receiving already
   resolves a scanned label to that day; only an expiry typed in a request is
   passed on as given and can still carry day `00`. Anything else is refused
   with a named error; a LotDate never holds a guess.
3. `StockUnit` carries one LotDate. A unit split off another keeps it.
4. **Units may merge only when SKU, owner, lot and `expiresOn` are all equal.**
   Two dates of one SKU in one bin are two units, as two owners already are.
5. **The date is a fact about the goods.** It changes no reservation, no usable
   quantity and no allocation order. A later decision may use it; this one does
   not. LotDate never reads a clock, so "expired" is not a property of a unit.
6. Migration `0047` adds nullable `lot TEXT` and `expires_on DATE` to
   `stock_units`. NULL means not recorded.

## Consequences

- No behaviour changes: no API, event, MCP tool or chart value changes, and
  nothing records a date yet.
- **Loose stock still has no date.** Every unit stays undated until stow,
  relocation and case break carry the LotDate. Until then rule 4 is a rule those
  operations must adopt, not one the ledger already keeps: `BreakCase` still
  merges by SKU and owner. The next change fixes this.
- The previous release keeps working on the new schema during a rolling deploy:
  it names its columns, inserts NULL into the new ones and leaves them alone on
  update. A rollback below `0047` drops whatever was recorded.
- **One limit on that rollout.** A pod older than `0047` that splits a dated unit
  (a cycle count shortfall in exact mode) writes the lost part undated, because
  it does not know the columns. It cannot happen while nothing records a date. A
  release that records dates must not run beside a release older than `0047`.
- `BinStockLevelChanged` stays per bin, SKU and owner: a level sums all dates.
- A bin can hold more stock units than before once dates are recorded, one per
  lot and date.

## Alternatives considered

1. **Read the date from the `Container`.** Rejected: loose stock has no
   container once its case is broken.
2. **A lot table that units point to.** Rejected for now: nothing here owns facts
   about a lot other than its date, and the join would be on every stock read.
3. **Keep the date as text, as the `Container` does.** Rejected: ordering needs a
   real date, and a bad date must be refused where it enters.
