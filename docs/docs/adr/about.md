---
slug: /adr
title: Architecture Decision Records
sidebar_label: About ADRs
description: Why this service keeps ADRs, the template it uses, and how to propose a new one.
---

# Architecture Decision Records

## What these are

An **Architecture Decision Record (ADR)** captures a single architecturally
significant decision, its context, and its consequences — at the moment it was
made, in the words that were true then.

The value is not the decision; it is the **context**. Six months later, the
code shows *what* was chosen and can never show *why*, or what the alternatives
were, or what was known at the time. A reader who does not know the why has two
bad options: assume the decision was arbitrary and change it, or assume it was
sacred and work around it. An ADR gives them a third.

## The format

These records use **Michael Nygard's template** — the de facto standard:

```markdown
# NNNN. Title (a short noun phrase)

## Status
Accepted | Proposed | Deprecated | Superseded by ADR-XXXX

## Context
The forces at play: technical, business, operational. What is true that makes
this a decision rather than an obvious default? Written in full sentences and
in the present tense, describing the situation as it is.

## Decision
The response to those forces, stated actively: "We will…"

## Consequences
What becomes easier and what becomes harder — both. A record with only
positive consequences has not been thought about.
```

One decision per file, numbered `0001-`, `0002-`, … Numbers are never reused
and files are never deleted.

## Immutability

**An accepted ADR is never edited to change its decision.** If a decision is
reversed, write a new ADR that supersedes it, and update the old one's
*Status* line to point at the successor. The historical record of what was
believed at the time is the entire asset.

Typos, broken links and formatting are of course fair game.

## The records

| # | Title | Status |
| --- | --- | --- |
| [0001](./0001-hexagonal-ports-and-adapters.md) | Hexagonal (ports & adapters) architecture | Accepted |
| [0002](./0002-chaotic-storage-over-fixed-slotting.md) | Chaotic (random) stow over fixed slotting | Accepted |
| [0003](./0003-revocable-reservations.md) | Revocable reservations over hard allocation | Accepted (amended by 0050 s3) |
| [0004](./0004-kafka-integration-events.md) | Kafka and a shared envelope for integration events | Superseded by [0024](./0024-cloudevents-mandatory-envelope.md) (envelope) |
| [0005](./0005-rfc-7807-problem-details.md) | RFC 7807 Problem Details for all error responses | Accepted |
| [0006](./0006-arch-go-fitness-tests.md) | arch-go fitness tests to enforce the dependency rule | Accepted |
| [0007](./0007-godog-bdd-acceptance-tests.md) | godog/Gherkin acceptance tests as executable specification | Accepted |
| [0008](./0008-mcp-inbound-adapter.md) | Model Context Protocol as an inbound adapter, not a new service | Accepted — auth/bearer/OAuth/`mcp.readKey` sections superseded by [0015](./0015-remove-rest-identity-layer.md) |
| [0009](./0009-product-classification-as-sku-master-data.md) | Product classification as SKU-level master data, enforced at stow time | Accepted — ownership superseded by [0034](./0034-product-master-owns-classification.md) |
| [0010](./0010-dot-hazard-class-and-same-bin-segregation.md) | Optional DOT hazard class and same-bin DOT segregation at stow time | Accepted |
| [0011](./0011-analytical-data-product.md) | Per-service analytical data product (report) via a separate analytics topic | Accepted (envelope superseded by [0024](./0024-cloudevents-mandatory-envelope.md)) |
| [0012](./0012-adopt-mfe-console-architecture.md) | Adopt the fleet's micro-frontend console architecture (ADR-0002 in `warehouse-ops-agent`) | Accepted |
| [0013](./0013-location-classification-via-facility-events.md) | Location classification from facility-layout's events, not a synchronous call | Accepted |
| [0014](./0014-rest-identity-adoption.md) | Adopt the fleet REST identity standard (static bearer keys, read/read-write scopes; `warehouse-ops-agent` ADR 0005) | Superseded by [0015](./0015-remove-rest-identity-layer.md) |
| [0015](./0015-remove-rest-identity-layer.md) | Remove the fleet REST identity layer (static bearer keys, read/read-write scopes) | Accepted |
| [0016](./0016-standard-metrics-convention.md) | Standard metrics convention across the fleet | Accepted |
| [0017](./0017-transactional-outbox.md) | Transactional outbox + relay for Kafka publishing | Accepted — per-key ordering amended by [0038](./0038-outbox-relay-attempt-cap.md) |
| [0018](./0018-idempotency-key-middleware.md) | Transactional Idempotency-Key middleware for POST /stock-receipts and POST /reservations | Accepted |
| [0019](./0019-optimistic-concurrency-version-column.md) | Optimistic concurrency (version column) for StockUnit, Bin, Reservation | Accepted |
| [0020](./0020-resilience-circuit-breaker-retry-dlq-shutdown.md) | Circuit breaker, read-only retry, Kafka DLQ, and graceful shutdown hardening | Accepted |
| [0021](./0021-kafka-producer-partition-key.md) | Key every integration/analytics Kafka message by its aggregate id, and route by Hash not LeastBytes | Accepted |
| [0022](./0022-horizontal-autoscaling-and-pgxpool-tuning.md) | Per-workload HorizontalPodAutoscaler and pgxpool MaxConns/statement_timeout tuning | Accepted |
| [0023](./0023-migrations-direct-postgres-connection.md) | Run golang-migrate against a direct Postgres connection, not PgBouncer | Accepted |
| [0024](./0024-cloudevents-mandatory-envelope.md) | CloudEvents 1.0 as the mandatory event envelope | Accepted — type catalogue extended by [0039](./0039-intra-site-relocation-stockrelocated-cloudevents.md) |
| [0025](./0025-bin-registration-endpoint-and-pick-location.md) | Declarative bin registration over REST (`PUT /bins/{binId}`), and the pick location (`binId`) on every reservation allocation | Accepted |
| [0026](./0026-housekeeping-sweeper-idempotency-keys-and-outbox.md) | Housekeeping sweeper for idempotency keys and published outbox rows | Accepted |
| [0027](./0027-mcp-eval-and-governance-suite.md) | MCP governance gate and eval suite (E1–E3) | Accepted |
| [0028](./0028-bootretry-boot-time-dial-retry.md) | Boot-time dial retry (bootretry) | Accepted |
| [0029](./0029-extra-architecture-fitness-tests.md) | Additional architecture fitness tests beyond the dependency rule | Accepted |
| [0030](./0030-site-scoped-transfer-allocation.md) | Site-scoped transfer allocation as a command/reply consumer | Accepted |
| [0031](./0031-publish-product-classified.md) | Publish ProductClassified through the outbox on both topics | Accepted — publication superseded by [0034](./0034-product-master-owns-classification.md) |
| [0032](./0032-confirm-pick-event-driven.md) | Confirm picks from a pick-completion event, not from a REST call | Superseded by [0035](./0035-confirm-pick-from-task-completed.md) |
| [0033](./0033-destination-transfer-receipt-custody.md) | Destination transfer receipt custody — stage, quarantine, stow | Accepted |
| [0034](./0034-product-master-owns-classification.md) | product-master owns product classification; this service keeps a local copy | Accepted |
| [0035](./0035-confirm-pick-from-task-completed.md) | Confirm an order's picks from fulfillment-execution's TaskCompleted, on the last pick | Accepted; per-line path added by [0036](./0036-per-line-confirm-pick.md) |
| [0036](./0036-per-line-confirm-pick.md) | Reservations store the order line; picks are confirmed per line | Accepted |
| [0037](./0037-stock-receipts-from-inbound-receiving.md) | Stock receipts from inbound-receiving: Good `ReceiptLineReceived` lines are booked as staged stock | Accepted |
| [0038](./0038-outbox-relay-attempt-cap.md) | Outbox relay attempt cap: `OUTBOX_MAX_ATTEMPTS` (default 20) excludes a poison row and logs it at ERROR | Accepted |
| [0039](./0039-intra-site-relocation-stockrelocated-cloudevents.md) | Intra-site stock relocation: `POST /relocations`, `StockRelocated`, RELOCATE tasks from TaskCompleted (slotting-optimization ADR 0010) | Accepted |
| [0040](./0040-bin-stock-level-changed-cloudevents.md) | `BinStockLevelChanged`: absolute per-(bin, sku) levels with a persisted version, raised from the ledger's own transaction (pick-face-replenishment) | Accepted |
| [0041](./0041-apply-replenish-task-as-replenishment-relocation.md) | A completed REPLENISH task (`TaskCompleted` with `request_ref`) is applied as a `REPLENISHMENT` relocation: `StockRelocated` + `BinStockLevelChanged` (pick-face-replenishment) | Accepted |
| [0042](./0042-postgres-and-kafka-are-the-only-runtime.md) | Postgres and Kafka are the only runtime: no in-memory mode, log publisher or permissive lookup; the relay and all four consumers are always on; a dead consumer ends the process; `/readyz` checks Postgres and Kafka | Accepted |
| [0043](./0043-promote-exception-facts-to-integration-topic.md) | Promote `DiscrepancyDetected`, `ItemUnlocated` and `ItemStowed` to `warehouse.inventory.events` with byte-identical data, for exception-management and returns-processing | Accepted |
| [0044](./0044-consume-return-line-staged.md) | Consume returns-processing's `ReturnLineStaged` through the same staged-receipt use case | Accepted |
| [0045](./0045-container-lpn-sealed-cases-breakcase-owner-segregated-stock.md) | Container (LPN), sealed cases and `BreakCase`; stock and reservations segregated by `ownerRef` | Accepted (amended by 0046, 0047 s4) |
| [0046](./0046-containers-no-site-on-carton-local-packaging-view.md) | Containers as built: the container site comes from the bin (no `site_id` on the carton), a local PackagingView of product-master pack levels, snake_case wire shapes, per-owner `BinStockLevelChanged` versions (amends 0045) | Accepted |
| [0047](./0047-bin-handling-unit-declared-event.md) | The bin handling unit arrives on `LocationSlotRegistered` (optional `handlingUnit`) and the new `LocationSlotHandlingUnitDeclared`; the facility cache reads both; amends 0045 section 4 (fail-closed unchanged) | Accepted |
| [0048](./0048-a2a-inbound-adapter.md) | A2A inbound adapter: a third driving adapter over the same use cases as REST and MCP; two curated skills derived from the MCP tools, `check_availability` (read) and `revoke_reservation` (write), in a message-only agent served by `cmd/a2a` on 8093; in-band RFC 7807 problems with REST's classification; A2A carries delegation only, facts still leave through the outbox | Accepted |
| [0049](./0049-adopt-the-fleet-rest-api-guideline.md) | Adopt the fleet REST API guideline: noun routes (`/stock-receipts`, `/stowages`, `/pick-confirmations`, `/cycle-counts`, `/case-breaks`), an `Idempotency-Key` on every POST with `409 idempotency-key-reused` and `Idempotency-Replayed` on replay, keyset-paged `{items, nextCursor}` collections; amends 0018 | Accepted |
| [0050](./0050-deterministic-forward-first-allocation.md) | Reservations draw a SKU's forward pick face (from the approved slot plan, a local read model fed by `SlotPlanApproved`) before its reserve bins, then smaller usable first, bin id, stock unit id; the order is the domain policy `allocation.Order`, not SQL; transfer allocation and sealed-case reservation unchanged; amends 0003 section 3 | Accepted |
| [0051](./0051-transfer-allocation-release.md) | Transfer allocation release: the cancel-after-allocation compensation leg — consume `TransferAllocationReleaseRequested`, resolve the origin reservation via RevokeReservation's logic, answer `TransferStockAllocationReleased` (`RELEASED` \| `ALREADY_RESOLVED`, both settle the saga), idempotent by transfer_line_id through the `transfer_allocation_releases` ledger; closes the gap network-inventory-planning's ADR-0003 documented | Accepted |
| [0052](./0052-held-stock-and-disposition.md) | Held stock and disposition: the `Damaged` lines of `ReceiptLineReceived` are booked as HELD units (reason `DAMAGED`) instead of dropped; a held unit has no usable quantity and cannot be reserved; dispositions `RELEASE`, `RETURN_TO_VENDOR`, `SCRAP`, `REWORK`; events `StockHeld`, `StockReleased`, `StockDispositioned`; REST list + disposition, MCP `list_held_stock` (L1); audit of every usable-quantity reader; supersedes 0037's "Damaged is not booked" | Accepted |
| [0053](./0053-idempotency-replay-classes.md) | Idempotency replay classes: every problem type declares FINAL, OUTCOME or RETRYABLE on its catalogue entry; a RETRYABLE refusal rolls the request back, key row included, so a retry under the same key executes; OUTCOME refusals (`reservation-already-resolved`, `transfer-scan-quarantined`) commit their writes with the stored answer. Narrows ADR 0018 and ADR 0049. | Accepted |
| [0054](./0054-tote-container-stock-per-container-container-aware-allocation.md) | Tote containers for the WCS: a Tote aggregate beside the sealed-case Container, one LPN namespace (`license_plates`), stock units tagged with their container, the tote's bin as its logical location, `allocations[].containerId`, a container-aware draw that amends ADR 0050 for container units only, and no loose stock in an `AutomatedStorage` bin. Additive. | Accepted |
| [0055](./0055-agent-authority-levels.md) | Agent authority levels (AS-1): every MCP tool declares `_meta` `com.warehouse/authority` and every A2A skill an `authority:L<n>` tag; the six reads (and the conditional report tool) are L1, `revoke_reservation` is L3 on MCP and A2A; no L2, no L4; pinned by the golden's `authority` column and a fitness test per adapter | Accepted |
| [0056](./0056-bin-level-resync.md) | Bin level resync: `resync-bin-levels [--site]` and the opt-in startup run (`BIN_LEVEL_RESYNC_ON_START`, default false, capped) re-emit the current level of every (bin, sku, owner) that holds stock or has published a level as `BinStockLevelChanged` with reason `RESYNC`, in keyset batches of 500 through the outbox; supersedes ADR 0040's no-backfill consequence | Accepted |
| [0057](./0057-cycle-count-overage-reconciliation.md) | Cycle-count overage reconciliation (resolves hot spot H8): a count that finds more than the records say records each surplus as an `OPEN` `CountOverage` (optionally split by an optional per-SKU `lines` breakdown); `ReconcileCountOverage` APPROVES it (a loose stock unit under the rules of a stow, `BinStockLevelChanged` reason `COUNT`, `CountOverageReconciled`) or REJECTS it (`CountOverageRejected`, nothing booked); a decided overage is 409 `count-overage-closed`; REST list + decision, MCP `list_count_overages` (L1) / `reconcile_count_overage` (L3), A2A skills; migration 0044; mirrors ADR 0052 | Accepted |
| [0058](./0058-receiving-holds-become-held-stock.md) | Receiving holds become held stock: inbound-receiving's `ReceiptLineHeld` (QC_PENDING or SUSPECT) is consumed on the inbound receipt consumer and booked as a `HeldUnit` through `HoldStock`, claim and outbox in one transaction; each hold is its own fact, `held_qty` is never read; only units still staged (a persisted ledger per SKU and owner) move into the hold and `StagedHoldShortfall` reports the stowed rest | Accepted |
| [0059](./0059-reservations-of-one-demand-are-serialised.md) | Reservations of one demand are serialised: each reservation request runs in one transaction whose first statement is a transaction-scoped advisory lock per `demandRef` (`pg_advisory_xact_lock`); the replay read, the lazy expiry and the commit happen under it, so two identical first attempts at the same moment hold the stock once; no migration, event or contract change | Accepted |
| [0060](./0060-out-of-service-locations.md) | A location facility-layout takes out of service takes no new stock: the facility cache consumes `LocationSlotTakenOutOfService` / `LocationSlotReturnedToService` ordered by the producer's instants, and every REST stow, transfer stow and relocation into an out-of-service bin is refused with 409 `location-out-of-service` (RETRYABLE); stock already there stays booked and reservable, a completed move is still booked | Accepted |
| [0062](./0062-exact-cycle-count-shortfall.md) | A cycle count shortfall can remove exactly the missing quantity: `COUNT_SHORTFALL_MODE=unit\|exact` (default `unit`, unchanged); `exact` splits the last touched loose unit, takes usable eaches before reserved ones, and the newest reservations' allocations follow the lost eaches | Accepted |
| [0063](./0063-count-tasks-and-count-policies.md) | Count tasks and per-site count policies: a task names a bin to count, the bin's cycle count completes it; automatic triggers are off until a site policy turns them on and need the exact shortfall mode | Accepted |
| [0064](./0064-stock-is-kept-per-lot-and-expiry.md) | Stock is kept per lot and expiry: a stock unit can carry an optional lot and an optional calendar date (`LotDate`), units merge only when SKU, owner, lot and date are all equal, and the date changes no reservation by itself; nothing records a date yet; migration 0047 | Accepted |
| [0066](./0066-booking-a-floor-count.md) | A floor count arriving on `TaskCompleted` is booked as the bin's cycle count (`COUNT_BOOKING_MODE`, default off); a bin whose level version moved since the task was raised is not booked: the task completes `RECOUNT_NEEDED` and a new one is raised | Accepted |
| [0067](./0067-short-pick-count-trigger.md) | fulfillment-execution's `PickShortReported` raises a `SHORT_PICK` count task for the bin and SKU where the site policy has `shortPickRecount` (default false; needs `COUNT_SHORTFALL_MODE=exact`); migration 0049 | Accepted |
| [0068](./0068-a-short-pick-books-what-was-picked.md) | `PickShortReported` books the picked eaches and leaves the rest of the reservation `ACTIVE`, before any recount | Accepted |
| [0069](./0069-staged-stock-is-kept-per-lot-and-date.md) | Goods lot and dates of `ReceiptLineReceived` are booked into staged stock per lot and date; the date follows the product's shelf-life rule, a local copy of `ProductShelfLifeDeclared`; migration 0050 | Accepted |

Each of these reconstructs a decision that is actually visible in this
repository's history, `CLAUDE.md`, `TASKS.md` or code — none is a generic
placeholder.

## Proposing a new one

1. Copy the template above into `docs/docs/adr/NNNN-short-kebab-title.md`,
   taking the next free number.
2. Open it with **Status: Proposed**.
3. Write the *Context* before the *Decision*. If the context does not make the
   decision feel inevitable, the context is incomplete — or the decision is
   wrong.
4. Fill in *Consequences* honestly, including the ones you dislike.
5. Add it to the table above and to `sidebars.ts`.
6. Raise it as a pull request; the discussion belongs on the PR, not inside the
   record.
7. On merge, flip the status to **Accepted**.

## What deserves an ADR

Something is architecturally significant if reversing it later would be
expensive — it constrains the structure of the code, pins a contract other
teams depend on, or is costly to undo.

**Yes:** the layering rule; how allocation works; the integration transport and
envelope; the error format on a public API; a quality gate that blocks merges.

**No:** which linter rules are enabled; a library upgrade; a refactor with no
external consequence. Padding the log with trivia makes the significant records
harder to find.
