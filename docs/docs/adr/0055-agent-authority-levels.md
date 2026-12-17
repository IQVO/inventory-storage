---
id: 0055-agent-authority-levels
slug: /adr/0055-agent-authority-levels
title: 0055. Agent authority levels on every MCP tool and A2A skill (AS-1)
sidebar_label: 0055. Agent authority levels (AS-1)
sidebar_position: 55
description: "ADR 0055: every MCP tool declares its Agentic Standard v2 authority level in tools/list _meta com.warehouse/authority and every A2A skill carries an authority:L<n> tag. Six reads are L1, revoke_reservation is L3 on both surfaces; no L2, no L4. Pinned by the tool registry golden's authority column and a fitness test per adapter."
---

# 0055. Agent authority levels on every MCP tool and A2A skill (AS-1)

## Status

Accepted (2026-12-06). Adopts the fleet rule `.claude/rules/fleet/agent-authority.md` (Agentic Standard v2, AS-1) for
this context. It changes no tool, skill, argument, annotation or use case: it adds a declaration to the surfaces
[ADR 0008](./0008-mcp-inbound-adapter.md), [ADR 0027](./0027-mcp-eval-and-governance-suite.md),
[ADR 0039](./0039-intra-site-relocation-stockrelocated-cloudevents.md),
[ADR 0045](./0045-container-lpn-sealed-cases-breakcase-owner-segregated-stock.md),
[ADR 0048](./0048-a2a-inbound-adapter.md) and [ADR 0052](./0052-held-stock-and-disposition.md) already define.

## Context

The fleet capability graph (warehouse-docs `docs/architecture/agent-capability-graph.json`) resolves an agent intent
against every context's tools and skills and derives the confirmation a caller must apply from each route's authority
level. Every route of this context was listed as `unclassified`: six MCP tools and two A2A skills declared no level, so
the supervisor could only admit them through an explicit pending list.

The levels (fleet rule): **L1** inform, reads facts and changes nothing; **L2** recommend, returns a proposal or a
ranking and changes nothing (read-only, raises no event); **L3** act on approval, changes state, a human confirmation
sits between the proposal and the call; **L4** acts within an envelope, only where an ADR of the owning context grants
it. The level documents the gating the CALLER applies: these surfaces are unauthenticated
([ADR 0015](./0015-remove-rest-identity-layer.md)), so the level is a declaration, not access control.

## Decision

1. **MCP.** Every `mcp.Tool` registers `Meta: authorityMeta(<level>)`, i.e. `_meta["com.warehouse/authority"]` on
   `tools/list` (`internal/adapters/inbound/mcp/authority.go`). The conditional report tool declares its level too.
2. **A2A.** Every Agent Card skill carries exactly one `authority:L<n>` tag beside its existing `read` / `write` tag.
3. **Levels.**

   | Surface | Tool / skill | ReadOnlyHint | Level | Why |
   | --- | --- | --- | --- | --- |
   | MCP | `check_availability` | true | L1 | Returns the usable quantity of one SKU (`GetUsable`): a fact, no ranking. |
   | MCP | `get_bin_occupancy` | true | L1 | Returns what one bin holds (`StockRepo.FindByBin`): a fact. |
   | MCP | `get_container` | true | L1 | Returns one container by LPN (`GetContainer`): a fact. |
   | MCP | `get_relocation` | true | L1 | Returns one applied relocation (`GetRelocation`): a fact. |
   | MCP | `list_held_stock` | true | L1 | Lists held units, oldest first (`ListHeldStock`); the order is a filter, not a recommendation; dispositions stay REST-only. |
   | MCP | `list_count_overages` | true | L1 | Lists the surplus cycle counts found, `OPEN` by default (`ListCountOverages`): a fact; added by [ADR 0057](./0057-cycle-count-overage-reconciliation.md). |
   | MCP | `reconcile_count_overage` | false (destructive) | **L3** | Changes state: an approval books a stock unit and publishes `CountOverageReconciled`, a rejection publishes `CountOverageRejected`; the decision is final (ADR 0057). |
   | A2A | `list_count_overages` | read | L1 | Same use case as the MCP tool of the same name. |
   | A2A | `reconcile_count_overage` | write | **L3** | Same use case, outbox and invariants as the MCP write. |
   | MCP | `get_inventory_flow_accuracy_report` (only when `REPORTS_BASE_URL` is set) | true | L1 | Returns report rows from `cmd/inventory-reports`: facts. |
   | MCP | `revoke_reservation` | false (destructive) | **L3** | Changes state: the reservation becomes REVOKED, its quantity returns to usable and `ReservationRevoked` is published through the outbox. |
   | A2A | `check_availability` | read | L1 | Same use case as the MCP tool of the same name. |
   | A2A | `revoke_reservation` | write | **L3** | Same use case, outbox and invariants as the MCP write. |

   No tool or skill is L2: none returns a proposal, a ranking or a suggested next action. No ADR grants L4, so the
   two writes are L3: a caller (the ops agent) must hold a human confirmation before it calls them.
4. **No surface change.** Every read already declared `ReadOnlyHint: true`, so no hint changed; the write keeps its
   annotations (`readOnlyHint: false`, `destructiveHint: true`, `idempotentHint: false`) and its single argument.
   `revoke_reservation` takes no idempotency key: it is not idempotent by contract (a second call on the same
   reservation is `reservation-already-resolved`, an OUTCOME answer under [ADR 0053](./0053-idempotency-replay-classes.md)),
   and adding a key would widen the surface, which this ADR does not do.
5. **Pinned.** `testdata/tool_registry.golden` gains a fourth column, `authority` (TSV: name, readOnly, destructive,
   authority). `TestEveryAgentToolDeclaresAuthority` runs in both adapter packages: the MCP half lists the full
   registry (reports client wired) over the real Streamable HTTP handler and asserts exactly one valid level per tool,
   ReadOnlyHint false ⇒ L3, read-only ⇒ L1 or L2, and the level of the table above; the A2A half asserts the same on
   the Agent Card (`write` tag ⇒ L3, otherwise L1/L2). Each half has a table test proving the sensor fails on a missing,
   duplicated, unknown, L4 or mismatched level. Deleting one declaration turns both the fitness test and the golden red.

## Consequences

- The fleet catalogue can classify this context's eight routes (the six MCP tools of the pinned registry, two skills;
  the conditional report tool is tagged too) instead of listing them `unclassified`: reads become confirmation `none`, `revoke_reservation` becomes `human` on
  both surfaces.
- A new tool or skill cannot ship untagged: the fitness tests reject an unknown or undeclared one, and the golden
  makes every level change a reviewed diff.
- Not done here: agent attribution (`initiated_by` on `ReservationRevoked` when the write arrives over MCP or A2A,
  AS-3), a stateless MCP handler and an idempotency key on the MCP write. Each needs its own decision.
- The released bundle `system/2.0.7/a2a/agent-card.json` is a snapshot of that release and is not edited; the next
  release bundle carries the tags.
