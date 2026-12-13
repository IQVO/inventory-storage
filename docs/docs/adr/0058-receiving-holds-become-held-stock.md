---
id: 0058-receiving-holds-become-held-stock
slug: /adr/0058-receiving-holds-become-held-stock
title: "0058. Receiving holds become held stock: consume ReceiptLineHeld"
sidebar_label: "0058. Receiving holds become held stock"
sidebar_position: 58
description: "ADR 0058: inventory-storage consumes inbound-receiving's ReceiptLineHeld (inbound-receiving ADR 0029) on the existing inbound receipt consumer and books the held Good units as a HeldUnit with the hold's reason (QC_PENDING or SUSPECT) through HoldStock, claim and outbox in one transaction. Each hold is its own fact. The receiving advice's held_qty is never read. Units already stowed or reserved are not reconciled yet."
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
6. **No new states.** The held unit is HELD (no usable quantity, never
   reservable) until a disposition (RELEASE, RETURN_TO_VENDOR, SCRAP, REWORK)
   settles it, exactly as for a Damaged line. exception-management already
   opens a case on `StockHeld`, whatever the reason.

## Consequences

- Good units receiving holds no longer become available-to-promise through
  this service's books: they are visible in `GET /held-stock` and in MCP
  `list_held_stock`, and settled by a disposition.
- **Not reconciled yet.** A staged receipt is not a persisted aggregate here:
  `ReceiveStock` only raises `StockReceived`, and the quantity becomes a
  `StockUnit` when an operator stows it. This service therefore cannot tell
  how much of a held line is still unstowed, or move a stowed or reserved part
  out of its bin. The hold is booked in full; if the same units are also
  stowed, they are counted twice until a cycle count or a disposition corrects
  it. Splitting the stowed or reserved part off (and raising a discrepancy for
  it) needs a per-line staged ledger and is left open; `DiscrepancyDetected`
  is bin-scoped and does not fit a receipt line.
- The stale `x-no-consumer-reason` on `StockHeld`, `StockReleased` and
  `StockDispositioned` is removed: exception-management declares all three.
- inbound-receiving keeps an `x-no-consumer-reason` on `ReceiptLineHeld` until
  it removes it in a follow-up on its own repo.
