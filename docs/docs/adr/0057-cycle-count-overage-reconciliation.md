---
id: 0057-cycle-count-overage-reconciliation
slug: /adr/0057-cycle-count-overage-reconciliation
title: "0057. Cycle-count overage reconciliation: a surplus is recorded, then a human books or rejects it"
sidebar_label: "57. Cycle-count overage reconciliation"
sidebar_position: 57
description: "ADR 0057: a cycle count that finds more than the records say no longer ends in a DiscrepancyDetected nobody acts on. RunCycleCount records each surplus as an OPEN CountOverage (optionally split by an optional per-SKU breakdown of the count); ReconcileCountOverage approves it (books a loose stock unit under the rules of a stow, BinStockLevelChanged reason COUNT, CountOverageReconciled) or rejects it (CountOverageRejected, nothing booked). REST, MCP (list L1, reconcile L3) and A2A; mirrors the held-stock disposition of ADR 0052."
---

# 0057. Cycle-count overage reconciliation

## Status

Accepted (2026-12-12). Resolves hot spot H8 of the event-storming board ("a cycle-count overage is reported, never
reconciled, needs a receiving process"), which [ADR 0002](./0002-chaotic-storage-over-fixed-slotting.md) point 5 had
recorded as a deliberate limit. Extends [ADR 0040](./0040-bin-stock-level-changed-cloudevents.md) (reason `COUNT` now
also rises), [ADR 0053](./0053-idempotency-replay-classes.md) (new problem types) and
[ADR 0055](./0055-agent-authority-levels.md) (two tools and two skills).

**Numbering.** This ADR takes 0057 and migration `0044_count_overages` on the assumption that the open bin-level resync
change (draft PR #373: ADR 0056, migration 0043, the `RESYNC` reason of `BinStockLevelChanged`) lands first. Nothing in
it is edited here.

## Context

`RunCycleCount` compares one bin-wide `countedQuantity` with the quantity the records hold in the bin. A **shortfall**
is reconciled on the spot: the units covering the difference become `Unlocated` and `ItemUnlocated` is raised. An
**overage** (more present than recorded) only published `DiscrepancyDetected` and
`CycleCountCompleted(discrepancy=true)` and saved nothing, with the comment "reconciling this upward requires a separate
receiving/audit process". No such process exists. The surplus stays physically in the bin and absent from the ledger
until somebody stows it again by hand, and nothing says which counts still wait for that.

The reason it was never automatic is real: **the count input carries no SKU.** `countedQuantity` is one number for the
whole bin, so the system cannot book "5 more eaches of what". Booking stock from a bare number would invent a SKU, and
a wrong guess puts phantom, reservable stock into usable inventory. The fix therefore cannot be "auto-reconcile".

Alternatives weighed:

1. **Auto-book the surplus against the SKU of the bin's existing stock.** Rejected: a chaotic bin can hold several
   SKUs, the surplus may be a different one, and the booked stock is immediately promisable to orders.
2. **Leave it to a downstream consumer of `DiscrepancyDetected` (exception-management).** Rejected for this decision:
   the owner of the ledger is this context; a sibling would have to call back to change it, and today it consumes the
   fact without any approval step.
3. **A separate receiving flow (a stow of the SKU the operator identifies).** That is what the operator does today and
   what the hot spot complains about: the surplus is not tied to the count, so nothing tracks it and a second stow can
   double-book it.
4. **Record the surplus as a claim and settle it with an explicit decision, mirroring held stock (ADR 0052).** Chosen.

## Decision

1. **The count may carry a per-SKU breakdown.** `POST /bins/{binId}/cycle-counts` accepts optional
   `lines[{sku, ownerRef?, counted}]`. Absent lines: the request and the behaviour are unchanged (one bin-wide
   quantity). Present lines must add up to `countedQuantity` (422 `count-lines-mismatch`) and repeat no
   `(sku, ownerRef)` (422 `duplicate-count-line`); both are refused before anything is read. A surplus beyond 32 bits is refused with 422 `count-quantity-too-large` rather than overflowing the ledger.
2. **A new aggregate `CountOverage`** (`internal/domain/stock/count_overage.go`), states `OPEN`, `APPROVED`,
   `REJECTED`, with an optimistic version (ADR 0019). It holds the count it came from (`count_id`), the bin, the
   quantity, the SKU and owner when the breakdown named them (**empty otherwise**) and, once decided, the decision
   instant, a note of at most 500 characters and the booked `stock_unit_id`. It is persisted in `count_overages`
   (migration `0044`, additive) and is **not** a `stock_units` row, so no usable-quantity read sees it.
3. **`RunCycleCount` records overages.** When `countedQuantity > systemQuantity` it publishes `DiscrepancyDetected`
   and `CycleCountCompleted` as before and, in the same unit of work, saves one `OPEN` overage per share of the
   surplus, all with one `count_id`. Without lines there is one overage naming no SKU. With lines, each line that
   counted more than the system holds of its `(sku, ownerRef)` claims its excess in line order, **trimmed so the shares
   never add up to more than the bin-wide surplus** (a line that counted less is a shortfall the bin-wide rule already
   settled; because the lines add up to the count, the excesses always cover the surplus). Shortfall handling is
   unchanged and still bin-wide. The response gains `countId` and `overages`, present only when overages were recorded.
4. **`ReconcileCountOverage` settles one overage.** `POST /count-overages/{id}/decisions` with
   `{decision: APPROVE|REJECT, sku?, note?}`, behind `RequireIdempotencyKey`; `GET /count-overages` (keyset page,
   filters `state`, `binId`) and `GET /count-overages/{id}` read.
   - **APPROVE**, in ONE `UnitOfWork`: refuse a closed overage; resolve the SKU (the recorded one, or the one the
     approval supplies when the count named none; a different SKU than the recorded one is 422
     `overage-sku-mismatch`, none at all 422 `overage-sku-required`); load the bin (404 `bin-not-found`); require a known
     site (`EffectiveSite`, else 409 `bin-site-unknown`); refuse an automated-storage bin (loose stock is not allowed
     there, ADR 0054); re-run the checks of `StowStock` (hazmat zone, temperature class, same-bin DOT segregation: 409
     with the typed `hazmat-*` errors); `bin.Occupy` (409 `bin-full`); create the unit with `stock.NewLooseUnit` (site
     from the bin, id from `Stock.NextID`, the overage's owner); save bin, unit and overage; track
     `BinStockLevelChanged` with reason `COUNT` for `(bin, sku, owner)`; publish `CountOverageReconciled`. Any refusal
     rolls everything back and the overage stays `OPEN` and decidable.
   - **REJECT**: books nothing, publishes `CountOverageRejected`.
   - A second decision on a decided overage is 409 `count-overage-closed` (typed `stock.ErrCountOverageClosed`).
   - The decision, like a disposition, is the human step between a proposal (the recorded surplus) and the booked
     fact: this is why the booked stock is not automatic.
5. **Two CloudEvents** on `warehouse.inventory.events`, entity `bin`, type prefix
   `com.warehouse.wms.inventory-storage.`, key = subject = bin id (so a count's `DiscrepancyDetected` and the decision
   on its overage stay ordered on one partition, ADR 0021), `dataschema` `...:events:<Event>:v1`:
   `bin.CountOverageReconciled` `{overage_id, bin_id, sku, quantity, decision, stock_unit_id}` and
   `bin.CountOverageRejected` `{overage_id, bin_id, sku?, quantity, decision}`. They are integration-only (no
   analytics projection). **No consumer reads them yet** (exception-management does not consume them): both carry
   `x-no-consumer-reason` in `apis/asyncapi.yaml`. The level change of an approval is already published as
   `BinStockLevelChanged` (COUNT). Golden files pin both.
6. **Replay classes (ADR 0053).** `count-overage-closed` is `RETRYABLE` like `held-unit-closed` (nothing committed, depends on the
   overage's state; a retry of the decision that succeeded replays its stored 200). `count-overage-not-found`, the
   validation answers and the SKU answers are `FINAL`; `bin-site-unknown` is `RETRYABLE`. The ADR 0053 table carries the
   new rows.
7. **Agent surfaces (ADR 0055).** MCP `list_count_overages` (read-only, **L1**, defaults to `OPEN`) and
   `reconcile_count_overage` (write, **L3**, annotated destructive: the charter requires it of every write and a
   decision is final); A2A skills of the same names (`authority:L1`, `authority:L3`). L3 is the highest tier this
   context has: no ADR grants L4, so a human confirmation sits between the OPEN overage and the decision. The MCP and
   A2A processes have no facility-layout feed, so their placement lookup is `facilitylayout.UnavailableLookup`: an
   approval of a **Hazmat or temperature-sensitive SKU fails closed (409
   `location-classification-unavailable`) there and is decided over REST**, while the local DOT segregation check still
   runs. This is the second write on the MCP registry; with the conditional report tool the registry now has nine tools,
   over the charter's "no more than 8": the justification is that this is the one decision the held-stock ADR left
   REST-only for lack of a use case, and the charter's second-reviewer approval applies to this PR.

## Consequences

- An overage is no longer lost: every surplus is an `OPEN` row somebody must decide, listable by age, bin and state.
  Booked stock is always traceable to the count that found it (`count_id`) and to a decision with a note.
- Only a human (or an agent holding a human confirmation) can raise usable stock from a count, and only with a named
  SKU; a bare bin-wide count still never invents one.
- `BinStockLevelChanged` reason `COUNT` now also rises (until now it only fell, on a shortfall). Consumers keep the
  highest version per `(bin, sku, owner)` and never relied on the direction (ADR 0040).
- The shortfall rule is still bin-wide and coarse: a count whose total matches but whose SKUs differ (one over, one
  short) reports no discrepancy. The breakdown is used only to name the stock of an overage. Per-SKU shortfall
  reconciliation is out of scope.
- The overage is booked as **loose** stock in the counted bin; a surplus that was a sealed case or a tote is not
  modelled and goes through the container flows.
- A decision is final: a wrongly approved overage is undone by a later count (a shortfall), not by reopening it.
- The migration takes number 0044 and leaves 0043 to #373; `golang-migrate` orders by version, so the gap on `develop`
  until #373 lands is harmless.
- The event consumers (exception-management, a sibling that could close its discrepancy exception on
  `CountOverageReconciled`/`CountOverageRejected`) are a follow-up; the messages are published and documented now so
  that change needs no producer work.
