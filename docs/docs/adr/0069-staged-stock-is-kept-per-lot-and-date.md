---
id: 0069-staged-stock-is-kept-per-lot-and-date
title: 69. Staged stock is kept per lot and date
---

# 69. Staged stock is kept per lot and date

## Status

Accepted. Builds on [ADR 0058](./0058-staged-stock-ledger-and-receiving-hold.md) and
[ADR 0064](./0064-stock-is-kept-per-lot-and-expiry.md).

## Context

inbound-receiving's `ReceiptLineReceived` is the only quantity authority and now
carries the optional `lot`, `expiry`, `best_before` and `production_date` of the
goods. It publishes no derived date. Which of them the goods expire on is a rule
of the product, which product-master publishes as `ProductShelfLifeDeclared`.

## Decision

1. The rule is kept as a local copy, `product_shelf_life`, fed by the existing
   product-master consumer and applied only when its version is newer.
2. The date goods expire on is the date of the rule's basis (`expiry` or
   `best_before`), else `production_date` plus the total shelf life. A product
   declared `NONE` has no date.
3. With no rule known for the product, the printed `expiry` or `best_before` is
   used, the earlier one when both are present. A production date alone gives no
   date.
4. The staged stock ledger keeps its `(sku, owner)` row and total. The dated
   parts of that total are rows of `staged_stock_lots`, one per lot and date.
   The units they do not cover are undated.
5. A draw that names no lot takes the undated units first, then lots without a
   date, then the latest dates. A receiving hold that names a lot takes that lot
   first.
6. Unusable text never refuses a receipt: the quantity is booked, the usable
   part is kept and the consumer logs which fields were dropped.

## Consequences

- No event, REST or MCP shape changes. A line with no lot and no dates behaves
  as before.
- A release without these tables draws the total only. The lots are trimmed to
  the total when next read, so no backfill or ordering of the rollout is needed.
- Stock units get no date from this: stows still record none, so the staged lots
  are drawn by the order above, not by what was really put away.
- A held unit keeps no lot or date, so a released one returns undated.
- A rule declared before this release was already consumed and skipped by the
  product-master consumer group. Until the product's rule changes, decision 3
  applies to it.

## Alternatives considered

- Add lot and date to the key of `staged_stock`: rejected, the previous
  release's upsert names the old key and would fail during a rollout.
- Store the four fields as read and resolve them at stow: rejected, the ledger
  would hold two entries for the same date of the same lot.
