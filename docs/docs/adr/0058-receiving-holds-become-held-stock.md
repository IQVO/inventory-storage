---
id: 0058-receiving-holds-become-held-stock
slug: /adr/0058
title: "0058. Receiving holds become held stock: consume ReceiptLineHeld"
sidebar_label: "0058. Receiving holds become held stock"
sidebar_position: 58
description: "ADR 0058: inventory-storage consumes inbound-receiving's ReceiptLineHeld (inbound-receiving ADR 0029) on the existing inbound receipt consumer and books the held Good units as a HeldUnit with the hold's reason (QC_PENDING or SUSPECT) through HoldStock, claim and outbox in one transaction. Each hold is its own fact. The receiving advice's held_qty is never read. Only units still staged (received, not yet stowed; a persisted ledger per SKU and owner) move into the hold; the stowed rest is reported by StagedHoldShortfall."
---

# 0058. Receiving holds become held stock: consume ReceiptLineHeld

## Status

Accepted (2026-12-13). Extends [ADR 0052](/docs/adr/0052) (held stock and
disposition) and [ADR 0037](/docs/adr/0037) (the inbound receipt handover).
Producer side: inbound-receiving ADR 0029.

## Context

inbound-receiving hands a received line over with `ReceiptLineReceived`; a
`condition=Good` line becomes staged stock here (ADR 0037). Receiving can then
declare Good units of that line held (a quality check is pending, or the goods
are suspect). Until now that hold raised nothing this service reads: the units
stayed staged, were stowed and became usable, available-to-promise stock. The
hold was only visible as `held_qty` on `ReceivingAdviceIssued`.

inbound-receiving now raises
`com.warehouse.wms.inbound-receiving.receipt.ReceiptLineHeld` on
`warehouse.inbound-receiving.events` for each explicit hold:
`{receipt_id, asn_number, line_no, sku, quantity, reason (QC_PENDING|SUSPECT),
owner_ref?, held_at}`, key = ASN number, so it follows the line's
`ReceiptLineReceived` on the same partition. ADR 0052 reserved `QC_PENDING`
and `SUSPECT` for this.

## Decision

1. **Same consumer.** `InboundReceiptConsumer` (topic
   `warehouse.inbound-receiving.events`, group from the mandatory
   `INBOUND_RECEIPT_CONSUMER_GROUP`, FirstOffset) routes `ReceiptLineHeld` to
   the new `HoldInboundReceiptLine` use case. No new topic, group or env var.
2. **One transaction.** `HoldInboundReceiptLine` claims the CloudEvents `id` in
   `processed_events` (consumer name `inbound-receipt-hold`) and runs the
   existing `HoldStock` in the same unit of work: one `HeldUnit` saved and one
   `StockHeld` through the outbox, with the hold's reason. A failure rolls both
   back and the redelivery is applied in full; a redelivered id is a no-op.
   `inventory.held_units{reason}` moves only after commit.
3. **Each hold is its own fact.** Two holds on one line are two held units;
   the quantity is the units of THAT hold. This service books from
   `ReceiptLineHeld` only and never from `ReceivingAdviceIssued.held_qty`
   (their sum), so nothing is counted twice.
4. **Reasons.** `stock.ParseReceivingHoldReason` accepts `QC_PENDING` and
   `SUSPECT` only. `DAMAGED` arrives as a line condition (ADR 0052), `OTHER` is
   not a receiving reason.
5. **Poison handling** follows the receipt consumer: a payload that does not
   decode, or an empty id, receipt id, line number or SKU, a non-positive
   quantity, another reason or an invalid owner is logged and committed past.
   A transient error is retried. A `ReceiptLineHeld` on a consumer with no
   holder wired is an error and is retried, never dropped.
6. **A staged stock ledger.** The units received and not yet stowed are kept
   per (SKU, owner) in `staged_stock` (migration 0045, aggregate
   `stock.StagedStock`, quantity never negative). Every receipt adds to it in
   the same transaction as its `StockReceived`: a Good inbound line (the
   line's owner), a return line (fleet-owned: the return carries no owner),
   `POST /stock-receipts` (fleet-owned) and a RELEASE disposition (the held
   unit's owner). The stows that place received goods draw from it:
   `StowStock` (`POST /stowages`, the optional `ownerRef`, fleet-owned when omitted; an invalid one is a 400), the first stow of a sealed container (its owner)
   and `FillTote` (the command's owner). Moves of stock already in a bin
   (`StowTote`, a container restow, `BreakCase`, relocation, replenishment)
   and the transfer stow (its own STAGED transfer receipt) never draw. The row
   is read `SELECT ... FOR UPDATE` inside the use case's transaction, so a
   concurrent stow and hold of one key serialise; the lock is
   transaction-scoped, never session-scoped, so it is safe behind PgBouncer
   transaction pooling. **Lock order:** every stow draws (locks the staged
   row) BEFORE it writes a bin, the bin level row or the stock unit, and the
   receipt and the hold take only the staged row and the outbox, so no two
   of them wait on each other in a cycle (a `40P01` deadlock would surface as
   a 500).
7. **A hold moves only what is staged.** `HoldInboundReceiptLine` moves
   `min(quantity, staged)` of the line's (SKU, owner) into the `HeldUnit`
   (none when nothing is staged) and raises the new additive
   `com.warehouse.wms.inventory-storage.stock.StagedHoldShortfall` for the
   rest (`requested_quantity`, `moved_quantity`, `shortfall_quantity`,
   `held_unit_id` when something moved; key = subject = SKU), in the same unit
   of work as the claim. The shortfall was already stowed or reserved: it
   stays where it is and a person decides. `DiscrepancyDetected` is not reused:
   it is bin-scoped (`bin_id`, `counted`, `system`) and the shortfall has no
   bin. Rejected: booking the hold in full (the stowed part would be counted
   twice) and holding from bins (the fact names no bin, so it would pick
   arbitrary ones).
8. **No new states.** The held unit is HELD (no usable quantity, never
   reservable) until a disposition (RELEASE, RETURN_TO_VENDOR, SCRAP, REWORK)
   settles it, exactly as for a Damaged line. exception-management already
   opens a case on `StockHeld`, whatever the reason.

## Consequences

- Good units receiving holds no longer become available-to-promise through
  this service's books: they are visible in `GET /held-stock` and in MCP
  `list_held_stock`, and settled by a disposition.
- A held unit is never also stowable: only staged units move into a hold, so
  nothing is counted twice. The part of a hold that was already stowed is
  reported by `StagedHoldShortfall` (consumed by exception-management, which
  opens one case per held receipt line) and stays usable until a person acts.
- **The ledger starts empty.** There is no history to backfill it from, so
  stock received before migration 0045 is not staged: a hold of such a line
  moves nothing and reports the whole quantity as shortfall.
- **A stow stays lenient.** A stow with nothing (or too little) staged is
  never refused: the ledger is floored at zero and the units it could not draw
  are counted in `inventory.staged_stow_overdraw_units`, the only place the
  gap shows. Expect it to be non-zero while pre-ledger staged stock is
  stowed.
- **A seller's loose stow must name the seller.** A `POST /stowages` without
  `ownerRef` draws the fleet row: a seller's staged units stowed that way stay
  staged (an overdraw on the fleet row) and a later seller hold would move
  units already in a bin. Clients stowing seller-owned stock send `ownerRef`;
  the stowed unit is then the seller's too.
- **The staged total is a 64-bit sum** (`staged_stock.quantity BIGINT`). A
  receipt that would overflow it is refused and changes nothing: `POST
  /stock-receipts` and a RELEASE answer 409 `staged-quantity-out-of-range`
  (the unit stays HELD), and a `ReceiptLineReceived` or `ReturnLineStaged`
  line is malformed, logged, counted
  (`inventory.inbound_receipt_units{outcome=staged_overflow}` for inbound
  lines) and committed past, never retried. A `ReceiptLineHeld` above
  2147483647 is malformed (`held_stock.quantity` is INTEGER).
- The ledger is per (SKU, owner), not per receipt line: a hold of one line
  can move units staged by another line of the same SKU and owner. They are
  the same goods for every stock question this service answers.
- The stale `x-no-consumer-reason` on `StockHeld`, `StockReleased` and
  `StockDispositioned` is removed: exception-management declares all three.
- inbound-receiving keeps an `x-no-consumer-reason` on `ReceiptLineHeld` until
  it removes it in a follow-up on its own repo.
