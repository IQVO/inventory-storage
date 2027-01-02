---
title: Domain Events
sidebar_label: Domain Events
sidebar_position: 5
description: The twenty-four past-tense domain events this context raises, who raises each, and which of them reach the broker.
---

# Domain Events

Twenty-four past-tense events (`internal/domain/shared/events*.go`). Twenty-three
are published to Kafka (`apis/asyncapi.yaml`); `LocationRecorded` stays in-process.
The catalog below lists the twelve events of the stock, reservation, count and
relocation paths; the transfer, container and held-stock events are in
[Which events flow where](#which-events-flow-where) and the
[Events page](/docs/api-reference/events). Only `StockRelocated` is built by an
aggregate (`internal/domain/relocation/relocation.go`); every other event is
published directly by a use case, and the *Raised by* column names the aggregate
or use case the fact is about. Every event carries an
`occurredAt` taken from the injected `Clock` port — never wall-clock time at
publish — so ordering is a domain fact rather than an infrastructure artefact.

```go
// internal/domain/shared/events.go
type DomainEvent interface {
	EventName() string
	OccurredAt() time.Time
}
```

The domain never depends on the publishing mechanism. Use cases hand events to
`ports.EventPublisher`; which adapter is behind it (log, buffered, Postgres
table, Kafka) is a composition-root decision.

## The catalog

| Event | Raised by | Raised when | Payload |
| --- | --- | --- | --- |
| `StockReceived` | StockUnit *(pre-location)* | `ReceiveStock` acknowledges inbound goods | `sku`, `quantity` |
| `ItemStowed` | StockUnit | `StowStock` succeeds — item-scan + location-scan both present | `sku`, `binId`, `quantity` |
| `LocationRecorded` | StockUnit | Immediately after `ItemStowed`; the bin now authoritatively holds this unit | `stockUnitId`, `binId` |
| `StockReserved` | Reservation | `ReserveStock` succeeds | `reservationId`, `sku`, `quantity`, `demandRef` |
| `ReservationExpired` | Reservation | A reservation's timeout elapses and is discovered at the next read (`GetReservationsByDemandRef`, `RevokeReservation`, `ConfirmPick`, or `ReserveStock`'s own idempotency lookup) — **lazy, not swept**, see below | `reservationId` |
| `ReservationRevoked` | Reservation | `RevokeReservation` succeeds | `reservationId` |
| `StockPicked` | Reservation | `ConfirmPick` consumes a reservation — from the REST route, or, in production, from `ConfirmPicksForOrder` on fulfillment-execution's `TaskCompleted`: for exactly the picked line when the event carries `line_no` ([ADR 0036](/docs/adr/0036)), on the order's last pick otherwise ([ADR 0035](/docs/adr/0035)) | `reservationId`, `sku`, `quantity` |
| `ItemUnlocated` | StockUnit | A cycle-count shortfall cannot account for stock | `stockUnitId`, `sku`, `binId`, `quantity` |
| `CycleCountCompleted` | `RunCycleCount` *(use case; publishes directly while it changes StockUnits, no Bin is loaded)* | Any cycle count finishes, clean or not | `binId`, `countedQty`, `systemQty`, `discrepancy` |
| `DiscrepancyDetected` | `RunCycleCount` *(use case; no Bin is loaded)* | A cycle count finds counted ≠ system | `binId`, `countedQty`, `systemQty` |
| `StockRelocated` | Relocation | `RelocateStock` moves a quantity of one SKU between two bins of one site — from `POST /relocations` or, for a completed `RELOCATE` task, from `ApplyRelocationTask` ([ADR 0039](/docs/adr/0039)), and for a completed `REPLENISH` task (reason `REPLENISHMENT`, `sourceRef` = the replenishment request id), from `ApplyReplenishTask` ([ADR 0041](/docs/adr/0041)) | `relocationId`, `siteId`, `sku`, `fromBin`, `toBin`, `quantity`, `reason`, `sourceRef` |
| `BinStockLevelChanged` | StockUnit ledger *(per bin and SKU)* | Any use case that moves a (bin, SKU) level, from the same transaction: stow, pick, relocate (source then destination), cycle-count shortfall, reserve, revoke / expiry ([ADR 0040](/docs/adr/0040)) | `siteId`, `binId`, `sku`, `onHand`, `reserved` (absolute levels), `version` (per bin and SKU), `reason` |

## Which events flow where

```mermaid
flowchart LR
  RS["ReceiveStock"] --> E1["StockReceived"]
  SS["StowStock"] --> E2["ItemStowed"]
  SS --> E3["LocationRecorded"]
  RES["ReserveStock"] --> E4["StockReserved"]
  REV["RevokeReservation"] --> E5["ReservationRevoked"]
  CP["ConfirmPick"] --> E6["StockPicked"]
  TC["TaskCompleted (consumed)<br/>PICK, order_ref, line_no: that line (ADR 0036)<br/>no line_no: last pick of the order (ADR 0035)"] --> CPO["ConfirmPicksForOrder"] --> CP
  CC["RunCycleCount"] --> E7["CycleCountCompleted"]
  CC --> E8["DiscrepancyDetected"]
  CC --> E9["ItemUnlocated"]
  EXP["lazy read"] --> E10["ReservationExpired"]
  TCR["TaskCompleted (consumed)<br/>RELOCATE (ADR 0039)"] --> ART["ApplyRelocationTask"] --> RLS["RelocateStock"]
  TCP["TaskCompleted (consumed)<br/>REPLENISH (ADR 0041)"] --> APT["ApplyReplenishTask"] --> RLS
  RLS --> E12["StockRelocated"]
  LVL["every stock-moving use case<br/>(stow, pick, relocate, count, reserve, revoke)"] --> E13["BinStockLevelChanged"]

  E2 & E4 & E5 & E8 & E9 & E12 & E13 --> KAF["warehouse.inventory.events<br/>integration topic"]
  E1 & E2 & E4 & E5 & E6 & E7 & E8 & E9 & E10 --> ANA["warehouse.inventory.analytics<br/>internal analytics topic"]
  E3 --> LOG["in-process only<br/>never leaves the service<br/>no consumer, decided 2026-10-06"]

  classDef wired fill:#0f766e,stroke:#134e4a,color:#fff;
  classDef local fill:#94a3b8,stroke:#475569,color:#0f172a;
  class E2,E4,E5,E8,E9,E12,E13,KAF wired;
  class LOG local;
```

**Nineteen of the twenty-four events go to the integration topic
`warehouse.inventory.events`** (`isIntegrationEvent` in
`internal/adapters/outbound/kafka/publisher.go`): `StockReserved` and
`ReservationRevoked` on the reservation path; the three transfer replies
(`TransferStockAllocated`, `TransferStockAllocationRejected`,
`TransferStockAllocationReleased`, [ADR 0030](/docs/adr/0030),
[ADR 0051](/docs/adr/0051)) and the receipt/stow facts `TransferReceiptStaged` and
`TransferStockStowed` ([ADR 0033](/docs/adr/0033)); `StockRelocated`
([ADR 0039](/docs/adr/0039)); `BinStockLevelChanged`, the per-bin absolute level
feed ([ADR 0040](/docs/adr/0040)); the promoted exception facts `ItemStowed`,
`ItemUnlocated` and `DiscrepancyDetected` ([ADR 0043](/docs/adr/0043)); the four
container events `ContainerRegistered`, `ContainerStowed`, `CaseBroken` and
`ContainerEmptied` ([ADR 0046](/docs/adr/0046)); and the held-stock facts
`StockHeld`, `StockReleased` and `StockDispositioned`
([ADR 0052](/docs/adr/0052)), plus `StagedHoldShortfall`, the part of a
receiving hold that was no longer staged ([ADR 0058](/docs/adr/0058)). The legacy `ProductClassified` (ADR 0034,
product-master ADR 0003) was removed at stage E (2026-10-17), together with its
republish command. The integration publisher's `Encode` returns nothing for the
other five (`StockReceived`, `StockPicked`, `ReservationExpired`,
`CycleCountCompleted`, `LocationRecorded`) — deliberate, not an oversight: those
are not part of the published integration contract.

**Twelve go to the internal analytics topic `warehouse.inventory.analytics`**
(`analyticsEventFor` in `internal/adapters/outbound/kafka/analytics_publisher.go`
and `heldAnalyticsEvent` in `held_events.go`): the nine types the projector folds
(`StockReceived`, `ItemStowed`, `ItemUnlocated`, `StockReserved`, `StockPicked`,
`ReservationExpired`, `ReservationRevoked`, `CycleCountCompleted`,
`DiscrepancyDetected`) and the three held-stock facts, which the projector
acknowledges without folding. Counted over the twenty-three published types:
eight reach both topics (`StockReserved`, `ReservationRevoked`, `ItemStowed`,
`ItemUnlocated`, `DiscrepancyDetected` and the three held-stock facts), four are
analytics-only (`StockReceived`, `StockPicked`, `ReservationExpired`,
`CycleCountCompleted`) and eleven are integration-only (the three transfer
replies, `TransferReceiptStaged`, `TransferStockStowed`, `StockRelocated`,
`BinStockLevelChanged` and the four container events). `LocationRecorded` goes
nowhere (no outbox row, no Kafka message — it has no consumer, so it stays
in-process by decision). `apis/asyncapi.yaml` documents both channels, so a
downstream team cannot mistake a documented analytics event for a wired
integration one.

## Wire catalogue

The published events of the stock, reservation, count, relocation and bin-level
paths, from the publishers' `Encode` methods
(`internal/adapters/outbound/kafka/publisher.go`,
`analytics_publisher.go`). The transfer replies, the container events and the
held-stock facts follow the same envelope and are documented per message in
`apis/asyncapi.yaml`; the held-stock facts also appear under *Consumed events*
below. All messages are CloudEvents 1.0 structured mode,
`source=/warehouse/inventory-storage`, routed with the `Hash` balancer on the
Kafka key (ADR 0021), and — always, since Postgres is the only runtime —
enqueued in `outbox_events` by the producing use case's transaction and
relayed by `cmd/inventory`.

| Event | Full CloudEvents `type` | Topic | Kafka key / `subject` | `data` fields | Producer use case | Known consumers |
| --- | --- | --- | --- | --- | --- | --- |
| StockReserved | `com.warehouse.wms.inventory-storage.reservation.StockReserved` | `warehouse.inventory.events` | reservation id / reservation id | `sku`, `quantity`, `demand_ref` | `ReserveStock` | `wes-work-planning` (decrements its observed usable) |
| StockReserved | same `type` | `warehouse.inventory.analytics` | reservation id / reservation id | `sku`, `reservation_id`, `quantity` | `ReserveStock` | `cmd/inventory-projector` |
| ReservationRevoked | `com.warehouse.wms.inventory-storage.reservation.ReservationRevoked` | `warehouse.inventory.events` | reservation id / reservation id | `sku`, `quantity`, `demand_ref` (enriched by repo lookup) | `RevokeReservation` (REST and MCP) | `wes-work-planning` (increments its observed usable) |
| ReservationRevoked | same `type` | `warehouse.inventory.analytics` | reservation id / reservation id | `reservation_id`, `sku` (enriched) | `RevokeReservation` | `cmd/inventory-projector` |
| ReservationExpired | `com.warehouse.wms.inventory-storage.reservation.ReservationExpired` | `warehouse.inventory.analytics` | reservation id / reservation id | `reservation_id`, `sku` (enriched) | lazy expiry in `GetReservationsByDemandRef`, `ReserveStock`, `RevokeReservation`, `ConfirmPick` | `cmd/inventory-projector` |
| StockPicked | `com.warehouse.wms.inventory-storage.reservation.StockPicked` | `warehouse.inventory.analytics` | reservation id / reservation id | `sku`, `reservation_id`, `quantity` | `ConfirmPick` (REST, and per reservation from `ConfirmPicksForOrder`, ADR 0035) | `cmd/inventory-projector` |
| StockReceived | `com.warehouse.wms.inventory-storage.stock.StockReceived` | `warehouse.inventory.analytics` | SKU / SKU | `sku`, `quantity` | `ReceiveStock` | `cmd/inventory-projector` |
| ItemStowed | `com.warehouse.wms.inventory-storage.stock.ItemStowed` | `warehouse.inventory.analytics` | SKU / SKU | `sku`, `bin_id`, `quantity` | `StowStock` | `cmd/inventory-projector` |
| ItemStowed | same `type` | `warehouse.inventory.events` | SKU / SKU | `sku`, `bin_id`, `quantity` (byte-identical to the analytics copy, [ADR 0043](/docs/adr/0043)) | `StowStock` | none today: returns-processing does not consume it (its Kafka consumers in `internal/adapters/inbound/kafka/` are `allocated_lines`, `manifests` and `product_classes`; its ADR 0003 defers closing the restock loop) |
| ItemUnlocated | `com.warehouse.wms.inventory-storage.stock.ItemUnlocated` | `warehouse.inventory.analytics` | SKU / stock unit id | `sku`, `bin_id`, `stock_unit_id`, `quantity` | `RunCycleCount` | `cmd/inventory-projector` |
| ItemUnlocated | same `type` | `warehouse.inventory.events` | SKU / stock unit id | `sku`, `bin_id`, `stock_unit_id`, `quantity` (byte-identical to the analytics copy, [ADR 0043](/docs/adr/0043)) | `RunCycleCount` | exception-management (opens cases from short counts) |
| CycleCountCompleted | `com.warehouse.wms.inventory-storage.bin.CycleCountCompleted` | `warehouse.inventory.analytics` | bin id / bin id | `bin_id`, `counted`, `system`, `discrepancy` | `RunCycleCount` | `cmd/inventory-projector` |
| DiscrepancyDetected | `com.warehouse.wms.inventory-storage.bin.DiscrepancyDetected` | `warehouse.inventory.analytics` | bin id / bin id | `bin_id`, `counted`, `system` | `RunCycleCount` | `cmd/inventory-projector` |
| DiscrepancyDetected | same `type` | `warehouse.inventory.events` | bin id / bin id | `bin_id`, `counted`, `system` (byte-identical to the analytics copy, [ADR 0043](/docs/adr/0043)) | `RunCycleCount` | exception-management (opens cases from short counts) |
| TransferReceiptStaged | `com.warehouse.wms.inventory-storage.stock.TransferReceiptStaged` | `warehouse.inventory.events` | transfer line id / transfer line id | `transfer_id`, `transfer_line_id`, `destination_site_id`, `sku`, `expected_quantity`, `received_quantity`, `variance` (signed, ADR 0033) | `StageTransferReceipt` | planning reconciliation (over/short is explicit, never absorbed) |
| TransferStockStowed | `com.warehouse.wms.inventory-storage.stock.TransferStockStowed` | `warehouse.inventory.events` | transfer line id / transfer line id | `transfer_id`, `transfer_line_id`, `destination_site_id`, `sku`, `received_quantity`, `stowed_quantity`, `allocations[]` (ADR 0033) | `StowTransferStock` | the only event that raises destination usable; `wes-work-planning` may project it |
| StockRelocated | `com.warehouse.wms.inventory-storage.stock.StockRelocated` | `warehouse.inventory.events` | relocation id / relocation id | `relocation_id`, `site_code`, `sku`, `from_bin`, `to_bin`, `quantity`, `reason` (`SLOTTING`/`CONSOLIDATION`/`MANUAL`/`REPLENISHMENT`), `source_ref` (always present, `""` when none), `occurred_at` ([ADR 0039](/docs/adr/0039), `REPLENISHMENT` by [ADR 0041](/docs/adr/0041)) | `RelocateStock` (`POST /relocations`, and `ApplyRelocationTask` on a RELOCATE `TaskCompleted`, and `ApplyReplenishTask` on a REPLENISH one) | slotting-optimization (slot-plan execution progress, its ADR 0010; must act only on `SLOTTING`), pick-face-replenishment (closes a request when `reason=REPLENISHMENT` and `source_ref` = the request id) |
| BinStockLevelChanged | `com.warehouse.wms.inventory-storage.stock.BinStockLevelChanged` | `warehouse.inventory.events` | `<bin>:<sku>` / `<bin>:<sku>` | `site_code`, `bin`, `sku`, `on_hand`, `reserved` (absolute levels after the change), `version` (per bin and SKU, strictly increasing), `reason` (`STOW`/`PICK`/`RELOCATE`/`REPLENISHMENT`/`COUNT`/`RESERVE`/`REVOKE`/`UNLOCATED`), `occurred_at` ([ADR 0040](/docs/adr/0040)) | every stock-moving use case, from its own transaction: `StowStock`, `StowTransferStock`, `ConfirmPick`/`ConfirmPicksForOrder`, `RelocateStock`, `RunCycleCount` (shortfall), `ReserveStock`, `AllocateTransferStock`, `RevokeReservation` and lazy expiry | pick-face-replenishment (forward-slot minimum detection) |
| LocationRecorded | — (not published; **decided 2026-10-06: stays in-process**, no consumer) | — | — | — | `StowStock` | none |

Consumed (not produced): `com.warehouse.wms.product-master.product.ProductClassified`
on `warehouse.product-master.events` feeds the local classification copy via
`ApplyProductClassification` ([ADR 0034](/docs/adr/0034)); on the same topic
`com.warehouse.wms.product-master.product.ProductPackLevelDeclared` and `ProductPackLevelRetired` feed the local
packaging view `pack_levels` via `ApplyPackLevel` ([ADR 0046](/docs/adr/0046)); `com.warehouse.wms.slotting-optimization.slotplan.SlotPlanApproved`
on `warehouse.slotting-optimization.events` replaces a site's forward-slot map (`forward_pick_face_plans`,
`forward_pick_faces`) via `ApplySlotPlan` ([ADR 0050](/docs/adr/0050)); and
`com.warehouse.wes.fulfillment-execution.task.TaskCompleted` on
`warehouse.fulfillment.events` confirms the order's picked reservations via
`ConfirmPicksForOrder`: exactly the picked line's reservation when the event
carries `line_no` ([ADR 0036](/docs/adr/0036)), the order's on its last pick
otherwise ([ADR 0035](/docs/adr/0035)) — and, for `task_type=RELOCATE`,
applies the move via `ApplyRelocationTask` → `RelocateStock`
([ADR 0039](/docs/adr/0039)), and for `task_type=REPLENISH` via
`ApplyReplenishTask` ([ADR 0041](/docs/adr/0041)) — and
`com.warehouse.wms.inbound-receiving.receipt.ReceiptLineReceived` on
`warehouse.inbound-receiving.events` books a received `Good` line as staged
stock via `BookInboundReceiptLine` → `ReceiveStock` (the same `StockReceived`
as `POST /stock-receipts`; a `Damaged` line is booked as
held stock, [ADR 0037](/docs/adr/0037), [ADR 0052](/docs/adr/0052)); on the same
topic `ReceiptCartonReceived` creates or links Containers via `LinkReceiptCarton`
([ADR 0045](/docs/adr/0045), [ADR 0046](/docs/adr/0046)); `com.warehouse.wms.returns-processing.disposition.ReturnLineStaged`
on `warehouse.returns-processing.events` books a RESTOCK handover as staged stock
through the same `ReceiveStock` seam via `BookReturnLine`
([ADR 0044](/docs/adr/0044)); and, on `warehouse.network-inventory-planning.events`,
`TransferAllocationRequested` and `TransferAllocationReleaseRequested` drive
`AllocateTransferStock` and `ReleaseTransferAllocation`
([ADR 0030](/docs/adr/0030), [ADR 0051](/docs/adr/0051)). The table below lists
each consumed type.

`dataschema` is `urn:warehouse:inventory-storage:events:<EventName>:v1` on
the integration topic and `urn:warehouse:inventory-storage:analytics:<EventName>:v1`
on the analytics topic.

### Consumed events

| Event | Full CloudEvents `type` | Topic | Consumer (group) | Effect |
| --- | --- | --- | --- | --- |
| ZoneRegistered | `com.warehouse.wms.facility-layout.zone.ZoneRegistered` | `warehouse.facility.events` | `facilitycache.Consumer` (per-process group `inventory-storage-facility-location-cache-<host>-<pid>-<ns>`, FirstOffset replay) | caches zone `hazmat` + `temperatureClass` by `zoneId` |
| LocationSlotRegistered | `com.warehouse.wms.facility-layout.locationslot.LocationSlotRegistered` | `warehouse.facility.events` | same | maps `locationCode` → `zoneId` (derived from the code when absent) |
| LocationSlotHandlingUnitDeclared | `com.warehouse.wms.facility-layout.locationslot.LocationSlotHandlingUnitDeclared` | `warehouse.facility.events` | same | sets the bin handling unit (`EACH`/`CASE`/`PALLET`) in the event-fed copy, last write wins per `locationCode` (ADR 0047); `LocationSlotRegistered` carries the same optional `handlingUnit` |
| LocationSlotDecommissioned | `com.warehouse.wms.facility-layout.locationslot.LocationSlotDecommissioned` | `warehouse.facility.events` | same | drops the slot, so it answers `Known=false` |
| LocationSlotTakenOutOfService | `com.warehouse.wms.facility-layout.locationslot.LocationSlotTakenOutOfService` | `warehouse.facility.events` | same | opens the bin's out-of-service period (`since`); every REST write of stock into the bin is refused with 409 `location-out-of-service` until it returns ([ADR 0060](/docs/adr/0060)) |
| LocationSlotReturnedToService | `com.warehouse.wms.facility-layout.locationslot.LocationSlotReturnedToService` | `warehouse.facility.events` | same | closes the period when `returnedAt` is not before its start; ordered by the producer's instants, so a replayed or late fact changes nothing ([ADR 0060](/docs/adr/0060)) |
| TaskCompleted | `com.warehouse.wes.fulfillment-execution.task.TaskCompleted` | `warehouse.fulfillment.events` | `TaskCompletedConsumer` (stable group from the mandatory `TASK_COMPLETED_CONSUMER_GROUP`, chart default `inventory-storage-confirm-pick`, FirstOffset, always on) | for `task_type=PICK` with `order_ref`: with the additive optional `line_no` ([ADR 0036](/docs/adr/0036)) confirms exactly the ACTIVE reservation of (`order_ref`, `line_no`) (`StockPicked`), skipping CONFIRMED/REVOKED/EXPIRED (expired counted) and leaving the order's other lines ACTIVE; nothing is counted. Without `line_no`, or for reservations with no `line_no`, the ADR 0035 fallback counts the pick for the order (`order_pick_progress`, one PICK task per order line) and, only on the LAST pick (count reaches the ACTIVE + CONFIRMED reservations), confirms every ACTIVE one. Claim, counter (fallback only) and confirmations in one transaction; no `order_ref` or no reservations is a no-op; a `line_no` outside 1..2147483647 is dead-lettered ([ADR 0036](/docs/adr/0036)). For `task_type=RELOCATE` ([ADR 0039](/docs/adr/0039)): `ApplyRelocationTask` reads the additive `sku`, `from_bin`, `to_bin`, `quantity`, `relocation_ref`, claims the CloudEvents `id` (consumer `task-completed-relocate`) and runs `RelocateStock` in one transaction (`StockRelocated`); a completion that can never apply (missing field, unknown bin, other site, same bin, insufficient usable, destination full) is dead-lettered at once. For `task_type=REPLENISH` ([ADR 0041](/docs/adr/0041)): `ApplyReplenishTask` reads the same additive fields plus the required `request_ref` (the replenishment request id), claims the `id` under consumer `task-completed-replenish` and runs `RelocateStock` with reason `REPLENISHMENT` and `source_ref` = `request_ref` in one transaction (`StockRelocated`, two `BinStockLevelChanged`); a missing `request_ref` is dead-lettered at once |
| ReceiptLineReceived | `com.warehouse.wms.inbound-receiving.receipt.ReceiptLineReceived` | `warehouse.inbound-receiving.events` | `InboundReceiptConsumer` (stable group from the mandatory `INBOUND_RECEIPT_CONSUMER_GROUP`, always on, FirstOffset) | for `condition=Good`: `BookInboundReceiptLine` claims the CloudEvents `id` (`processed_events`) and runs `ReceiveStock` in one transaction, so one `StockReceived` (analytics topic) per id, staged and not yet usable ([ADR 0037](/docs/adr/0037)); for `condition=Damaged`: `BookInboundReceiptLine` claims the `id` and runs `HoldStock` in one transaction, so one `StockHeld` per id, never usable ([ADR 0052](/docs/adr/0052)); an empty `sku`, a non-positive `quantity` or an unknown `condition` is logged and committed past |
| ReceiptLineHeld | `com.warehouse.wms.inbound-receiving.receipt.ReceiptLineHeld` | `warehouse.inbound-receiving.events` | `InboundReceiptConsumer` (same group as `ReceiptLineReceived`) | `HoldInboundReceiptLine` claims the CloudEvents `id` and, in one transaction, moves `min(quantity, staged)` of the line's (SKU, owner) from the staged stock ledger into a `HeldUnit` through `HoldStock` (one `StockHeld`, reason `QC_PENDING` or `SUSPECT`, never usable; none when nothing is staged) and raises `StagedHoldShortfall` for the rest; each hold is its own fact and `held_qty` on the receiving advice is never read ([ADR 0058](/docs/adr/0058)); an undecodable payload or an invalid hold is logged and committed past |
| ReceiptCartonReceived | `com.warehouse.wms.inbound-receiving.receipt.ReceiptCartonReceived` | `warehouse.inbound-receiving.events` | `InboundReceiptConsumer` (same group as `ReceiptLineReceived`) | `LinkReceiptCarton` claims the CloudEvents `id` and creates or links the Containers of the carton ([ADR 0045](/docs/adr/0045), [ADR 0046](/docs/adr/0046)); it never books a quantity |
| ReturnLineStaged | `com.warehouse.wms.returns-processing.disposition.ReturnLineStaged` | `warehouse.returns-processing.events` | `ReturnLineConsumer` (stable group from the mandatory `RETURN_LINE_CONSUMER_GROUP`, always on) | `BookReturnLine` claims the `id` (consumer `return-line-staged`) and runs `ReceiveStock` in one transaction, so one `StockReceived` (analytics topic) per id, staged and not yet usable ([ADR 0044](/docs/adr/0044)); an empty `sku`, a non-positive `quantity`, an empty `disposition_id` or a `condition` other than `Good` is logged (WARN) and committed past |
| TransferAllocationRequested | `com.warehouse.wes.network-inventory-planning.transfer.TransferAllocationRequested` | `warehouse.network-inventory-planning.events` | `Consumer` in `transfer_consumer.go` (stable group from the mandatory `TRANSFER_ALLOCATION_CONSUMER_GROUP`, chart default `inventory-storage-transfer-allocation`) | `AllocateTransferStock` decides the allocation and replies `TransferStockAllocated` or `TransferStockAllocationRejected` on this service's own integration topic through the outbox ([ADR 0030](/docs/adr/0030)); a payload that can never apply is logged (WARN) and committed past, there is no DLQ on this topic |
| TransferAllocationReleaseRequested | `com.warehouse.wes.network-inventory-planning.transfer.TransferAllocationReleaseRequested` | `warehouse.network-inventory-planning.events` | same | `ReleaseTransferAllocation` resolves the origin reservation of a transfer cancelled after allocation, idempotent by `transfer_line_id`, and replies `TransferStockAllocationReleased` through the outbox ([ADR 0051](/docs/adr/0051)) |
| SlotPlanApproved | `com.warehouse.wms.slotting-optimization.slotplan.SlotPlanApproved` | `warehouse.slotting-optimization.events` | `SlotPlanConsumer` (group `SLOT_PLAN_CONSUMER_GROUP`, default `inventory-storage-slot-plan`, replays from the first offset for a new group) | `ApplySlotPlan` replaces the site's forward-slot map (`forward_pick_face_plans`, `forward_pick_faces`) in one transaction with the `id` claim, only when `approved_at` is later than the held plan's; `SlotPlanGenerated` and `SlotPlanRejected` are committed past ([ADR 0050](/docs/adr/0050)) |
| ProductClassified, ProductPackLevelDeclared, ProductPackLevelRetired | `com.warehouse.wms.product-master.product.<Event>` | `warehouse.product-master.events` | `ProductMasterConsumer` (stable group from the mandatory `PRODUCT_MASTER_CONSUMER_GROUP`, always on) | `ProductClassified`: `ApplyProductClassification` upserts the local classification copy when its `version` is greater than the stored one ([ADR 0034](/docs/adr/0034)); the two pack-level events feed the local packaging view `pack_levels` via `ApplyPackLevel` ([ADR 0046](/docs/adr/0046)); the other product-master types are committed past |
| StockHeld, StockReleased, StockDispositioned | `com.warehouse.wms.inventory-storage.stock.<Event>` | `warehouse.inventory.events` and `warehouse.inventory.analytics` | none yet (`x-no-consumer-reason` in `apis/asyncapi.yaml`); the projector acknowledges the types it does not fold | held-stock facts (ADR 0052): key = subject = held unit id; `StockHeld` on a Damaged line, `StockReleased` + `StockDispositioned` (+ the `StockReceived` of the release) on RELEASE, `StockDispositioned` on every other decision |
| StagedHoldShortfall | `com.warehouse.wms.inventory-storage.stock.StagedHoldShortfall` | `warehouse.inventory.events` | exception-management (opens one case per held receipt line) | a receiving hold asked for more units than were still staged ([ADR 0058](/docs/adr/0058)): key = subject = SKU; `requested_quantity`, `moved_quantity` (held), `shortfall_quantity` (already stowed, not held), `held_unit_id` when something moved; integration topic only |
| all nine analytics types above | `com.warehouse.wms.inventory-storage.*` | `warehouse.inventory.analytics` | `cmd/inventory-projector` (group `inventory-analytics`, FirstOffset) | upserts `flow_accuracy_rollup`, dedupes on the CloudEvents `id`; a `ProductClassified` on the same topic would be acknowledged and ignored (none is published there since ADR 0034) |

Any other `type` on `warehouse.facility.events` is ignored; a message that
is not a valid CloudEvent is dead-lettered to `warehouse.facility.events.dlq`.
The projector WARN-logs and skips invalid messages instead. On
`warehouse.fulfillment.events` every type other than `TaskCompleted` is
committed past; a `TaskCompleted` with an undecodable payload, or whose handling
keeps failing after 5 attempts, is dead-lettered to
`warehouse.fulfillment.events.dlq`, and a message that is not a CloudEvent is
skipped with a sampled WARN. A completed pick on the counting fallback before the
order's last one only
advances the internal `order_pick_progress` counter; it raises no event and
changes no contract, and a per-line pick (ADR 0036) writes no counter at all.
A short pick publishes no `TaskCompleted`: `PickShortReported` books the eaches
picked and the rest stays reserved ([ADR 0068](/docs/adr/0068)).

## Lazy expiry: no sweeper, resolved at the next read

`ReservationExpired` and `Reservation.Expire()` exist in the domain and are
unit-tested, and **are now genuinely raised** — but not by a background
sweeper. The decision (2026-09-26, see [ADR 0003](/docs/adr/0003-revocable-reservations))
is **lazy expiry**: a timed-out reservation is discovered and resolved the
next time it is read, not on a schedule. Every read path that can return a
`Reservation` runs the same check first — `GetReservationsByDemandRef`,
`RevokeReservation`, `ConfirmPick`, and `ReserveStock`'s own idempotency
lookup — so there is no window where a stale `ACTIVE` reservation can be
returned to a caller:

- if the reservation is `ACTIVE` and past `expiresAt`, the read transitions
  it to `EXPIRED`, returns its allocated quantity to the owning `StockUnit`'s
  usable pool, persists both changes, and publishes `ReservationExpired`
  through the same `ports.EventPublisher` every other domain event uses —
  all before the read returns;
- if it is already `EXPIRED`, `CONFIRMED`, or `REVOKED`, the read is a no-op:
  the event is never raised twice for the same reservation;
- `Reservation.Confirm(now)` still independently returns `ErrExpired` past
  `expiresAt` as a second line of defence — but by the time `ConfirmPick`
  reaches that call, the lazy-expiry check on its own read has usually
  already resolved the reservation to `EXPIRED`, so the caller sees
  `ErrAlreadyResolved` instead.

The practical consequence: a reservation nobody revokes still holds quantity
out of usable until it is *read* — there remains no proactive reclaim of
quantity for a reservation that both times out **and** is never looked up
again. **Decided 2026-10-06: kept** — lazy expiry stays, with no sweeper
(ADR 0003; pick confirmation from fulfillment-execution's `TaskCompleted`,
[ADR 0035](/docs/adr/0035), [ADR 0036](/docs/adr/0036), resolves a picked line's
reservation (the order's, on the counting fallback) when its pick completes,
which narrows the gap further — a pick that completes after the timeout is
skipped and counted, not recovered). That is judged an acceptable
trade-off for this service's read
volume; if it stops being one, the fix is a scheduled read (e.g. a periodic
call to `GetReservationsByDemandRef` or a dedicated sweep use case), not a
change to the lazy check itself. `apis/asyncapi.yaml` documents
`ReservationExpired`'s payload; it reaches the analytics topic
(`warehouse.inventory.analytics`) the same way `ReservationRevoked` does, via
`kafka/analytics_publisher.go`.

## Naming conventions

Two conventions coexist, and the difference is worth understanding.

### In-process: bare past-tense names

`shared.DomainEvent.EventName()` returns the bare name — `"StockReserved"`,
`"ItemStowed"`. That is the domain's own vocabulary and it deliberately carries
no transport or platform naming.

### On the wire: reverse-DNS CloudEvents `type`

The platform-wide convention, shared across the fleet's services:

```text
com.warehouse.<subdomain>.<bounded-context>.<entity>.<EventName>
```

All lowercase except the final PascalCase event name. For this context the
subdomain segment is `wms` and the bounded context is `inventory-storage`:

```text
com.warehouse.wms.inventory-storage.stock.ItemStowed
com.warehouse.wms.inventory-storage.reservation.ReservationRevoked
com.warehouse.wms.inventory-storage.bin.CycleCountCompleted
```

Entity segments group by the aggregate that raises the event: `stock`,
`reservation`, `bin`.

`StockPicked` is grouped under `reservation` rather than `stock`, because it is
emitted by `ConfirmPick` when a reservation is consumed and the reservation id
is the only identity it carries.

## What the Kafka adapters emit

Every message is a **CloudEvents 1.0** event in structured mode — the only
envelope ([ADR-0024](../adr/0024-cloudevents-mandatory-envelope.md)). The
integration publisher (`warehouse.inventory.events`) and the analytics
publisher (`warehouse.inventory.analytics`) both build it through
`internal/adapters/kafka/cloudevents`:

```json
{
  "specversion": "1.0",
  "id": "9f1c2d3e-4b5a-4c6d-8e7f-0a1b2c3d4e5f",
  "source": "/warehouse/inventory-storage",
  "type": "com.warehouse.wms.inventory-storage.reservation.StockReserved",
  "subject": "res-1",
  "time": "2026-08-21T22:00:00Z",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:inventory-storage:events:StockReserved:v1",
  "data": { "sku": "SKU-1", "quantity": 6, "demand_ref": "order-42" }
}
```

The `id` is minted once when the event is encoded and stored inside the
outbox row, so a relay redelivery carries the same `id`. See the
[Events page](/docs/api-reference/events) for every type and payload.

## A detail worth knowing: `ReservationRevoked` enrichment

The domain event `ReservationRevoked` carries only a `reservationId` — the
aggregate has no reason to repeat data the reservation already holds. But the
integration contract promises `{sku, quantity, demand_ref}`, because the
downstream projection is keyed by SKU and cannot do a lookup.

The Kafka adapter bridges that gap by re-reading the reservation through
`ReservationRepo` at publish time:

```go
case shared.ReservationRevoked:
	res, err := p.reservations.FindByID(ctx, e.ReservationID)
	if err != nil { return err }
	if res == nil { return ErrReservationNotFound }
	data = reservationData{SKU: res.SKU().String(), Quantity: res.Quantity().Int(), DemandRef: res.DemandRef()}
```

This is the right place for it: enrichment for a downstream consumer's
convenience is an **adapter** concern, and putting the extra fields on the
domain event to save a lookup would let an integration requirement leak into
the domain model. The use case saves the reservation before publishing, so the
lookup always succeeds; `ErrReservationNotFound` exists as a guard, not as an
expected path.

## Read models are projections

`CLAUDE.md` states it as a rule: read models (usable-by-SKU, bin occupancy) are
**projections from events**, not separately-maintained aggregates. Inside this
service, `GetUsable` projects from `StockUnit`s at read time. Across the
boundary, `wes-work-planning` projects `StockReserved` / `ReservationRevoked`
into its own `UsableInventoryObserved` read model keyed by SKU. Same discipline,
two scopes.
