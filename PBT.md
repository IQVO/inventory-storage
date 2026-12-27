# Property-based, model-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md` (wave 2 standard: model-based tests per aggregate, property/fuzz per class, mutation on PRs). Run: `make prop` (rapid, 1000 checks, every test whose name contains `Prop`), `make fuzz-smoke` (every `Fuzz*`, 10s each), `make mutation` (gremlins per class-A package, the `mutation-fast` CI job).

## Model-based coverage

Every package under `internal/domain/*` and the main use-case service, sorted into the standard's classes
(A stateful aggregate with commands, B pure policy / value object, C read model, D untrusted-input decoder,
E nothing to test).

| Package | Class | What | Tests |
|---|---|---|---|
| `domain/stock` | A | `StockUnit` (Reserve, ReserveFor, ReserveWhole, ReleaseReservation, Pick, RelocateOut, AddQuantity, MoveTo, MarkUnlocated, SplitOffUnlocated) | `TestStockUnitModelProp` (+`Coverage`), upgraded from wave 1 |
| `domain/stock` | A | `CountOverage` (ResolveSKU, Approve, Reject) | `TestCountOverageModelProp` (+`Coverage`) |
| `domain/stock` | A | `HeldUnit` (Decide, Reserve, WithLPNs) | `TestHeldUnitModelProp` (+`Coverage`) |
| `domain/stock` | A | `StagedStock` (Receive, Stow, Hold) | `TestStagedStockModelProp` (+`Coverage`) |
| `domain/stock` | D | enum parsers (overage state/decision, hold reason, receiving hold reason, disposition, pack state) | `FuzzParseStockValues` |
| `domain/stock` | B/D | `LotDate` (NewLotDate, Equal, CompareDate) | `TestLotDateCalendarProp`, `FuzzNewLotDate` |
| `domain/reservation` | A | `Reservation` (Revoke, Confirm, Expire, IsExpired, MoveAllocation) | `TestReservationLifecycleProp` (+`Coverage`), upgraded from wave 1; `TestMoveAllocationConservesQuantityProp` |
| `domain/reservation` | B | `PageAfter.Admits` keyset cursor | `TestPageAfterAdmitsProp`; wave 1 `FuzzValidLineNo` |
| `domain/container` | A | `Container` (Stow, Break, Decant, EmptyWhole) | `TestContainerModelProp` (+`Coverage`) |
| `domain/container` | A | `Tote` (PlaceIn) | `TestToteModelProp` (+`Coverage`) |
| `domain/container` | B/D | `ValidLPN`, `ParseHandlingUnit`, `AcceptsSealedCase`/`AcceptsLoose` | `TestLPNShapeProp`, `TestHandlingUnitProp`, `FuzzParseHandlingUnit`; `PendingLink` is a plain record (E) |
| `domain/location` | A | `Bin` (Occupy, Release, Resize; EffectiveSite/BelongsToSite/IsAtSite observed) | `TestBinModelProp` (+`Coverage`); `HoldsContainersOnly` is a one-line constant compare (E) |
| `domain/transfer` | A | `Receipt` (MarkStowed) | `TestTransferReceiptModelProp` (+`Coverage`) |
| `domain/transfer` | B | `Allocation`, `Release`, `Exception` (immutable saga records, replay checks) | `TestTransferReplayProp` |
| `domain/relocation` | A | `Relocation.Apply` over units and two bins | `TestRelocationModelProp` (+`Coverage`); `FuzzNewRelocationSpec` (D) |
| `domain/allocation` | B | `Order`, `OrderFor`, `SiteMap` | `TestOrderProp`, `TestOrderForProp`, `TestSiteMapSupersedesProp` |
| `domain/packaging` | B/D | `PackLevel.Active`, `ParseLevel`, `NewPackLevel` | `TestPackLevelActiveProp`, `TestParseLevelProp`, `FuzzNewPackLevel` |
| `domain/product` | B/D | `ProductClassification` (immutable), `Incompatible`, parsers | `TestClassificationRulesProp`, `TestIncompatibleProp`, `FuzzParseClassificationValues` |
| `domain/shared` | B/D | `Quantity`, `OwnerRef`, `SiteID`, `SKU`, `BinId` | `TestQuantityArithmeticProp`, `TestQuantityConstructorsProp`, `TestValueObjectsProp`, `FuzzValueObjects`; the event constructors are plain records pinned by the Kafka golden tests (E) |
| `domain/shared/gs1` | D | GS1 scan/GTIN/SSCC parsers (template-owned, byte-identical) | wave 1 `FuzzParseScan`; GTIN round trip checked from `FuzzNewPackLevel` |
| `application/usecases` | A (service) | `ReserveStock` + `RevokeReservation` + `ConfirmPick` over the in-memory adapters | `TestReservationServiceModelProp` (+`Coverage`) |

No class C package lives under `internal/domain`: the projections are in `internal/analytics` and the Postgres adapter (integration tests cover them).

How the model tests are built (STANDARD section 2):

- Each harness keeps an independent model (counters, maps and the state enum; it never calls the aggregate's
  helpers) and has one action per command plus an observe action. Generators include the boundary values
  (0, -1, exactly free/occupied, the 500-rune note limit in 1- and 2-byte runes, `MaxInt64` for the staged
  ledger, instants within 2s of a deadline) and the commands that are illegal in the current state.
- Every action compares the returned value and error (`errors.Is` with the documented sentinel) with the model,
  then compares every getter, so a refused command that changes anything fails.
- The invariant action (`""`) re-checks the ranges and rebuilds the aggregate from what a repository persists
  (`Rehydrate*`/`Snapshot` from the getters) and requires the same aggregate.
- `modelCoverage` (`model_coverage_test.go`, one copy per package) counts actions and model states;
  `Test...PropCoverage` fails unless every action ran and every non-initial state was reached.
- All harnesses use `t.Repeat`; no explicit step loop was needed.
- The application test tees the use cases' publisher through the real Kafka `Publisher.Encode` and decodes
  the CloudEvents back: the model predicts the type, subject and count on the wire (`StockReserved` and
  `ReservationRevoked`; `ReservationExpired` and `StockPicked` are not integration events), the domain event
  counts, usable stock and every stored status. A replay of `(demandRef, sku, qty)` must return the same
  reservation and publish nothing. Lazy expiry is modelled: a timed-out ACTIVE reservation keeps its stock
  until a lookup of it (or of its demand) resolves it.

Every new property was checked against a hand mutation (an inverted or widened guard in the production code,
28 mutations, scripted locally and not committed): each one failed and shrank (rapid
printed a seed; the fuzz targets wrote a crasher), then the code was restored and `testdata/` removed.

## Fuzz targets (Go native fuzzing)

| Target | Package | Input | Contract |
|---|---|---|---|
| `FuzzParseScan` | `internal/domain/shared/gs1` | raw scanner string | never panics |
| `FuzzValidLineNo` | `internal/domain/reservation` | any int | agrees with 1..MaxLineNo |
| `FuzzValueObjects` | `internal/domain/shared` | any string | owner ref / site id / SKU / bin id agree with their documented shape, accepted values round trip |
| `FuzzParseStockValues` | `internal/domain/stock` | any string | each enum parser accepts exactly its names unchanged, refuses the rest with its sentinel |
| `FuzzNewLotDate` | `internal/domain/stock` | lot and date strings from a label or a row | refused with a named error, or a real calendar date whose text parses back to an equal value |
| `FuzzParseHandlingUnit` | `internal/domain/container` | bin handling unit from the layout | agrees with an ASCII case-folding oracle; a bin takes sealed cases xor loose |
| `FuzzNewRelocationSpec` | `internal/domain/relocation` | every relocation field | accepted spec kept as given, else a documented error; `ParseReason` exact |
| `FuzzNewPackLevel` | `internal/domain/packaging` | a pack-level master-data row | accepted row in shape, GTINs re-parse to themselves, else `ErrInvalidPackLevel` |
| `FuzzParseClassificationValues` | `internal/domain/product` | tag / temperature string, DOT class int | exact names accepted unchanged, else the sentinel |
| `FuzzConsumersHandleEventData` | `internal/adapters/inbound/kafka` | a valid CloudEvent envelope, any `data`, any known type | every consumer returns nil, never panics |
| `FuzzConsumersHandleRawMessage` | `internal/adapters/inbound/kafka` | any bytes on the topic | every consumer returns nil, never panics |
| `FuzzDecodeCursor` | `internal/adapters/inbound/http/page` | cursor string | `ErrInvalidCursor` or a position that re-encodes to itself |
| `FuzzLimitAndCursorQuery` | `internal/adapters/inbound/http/page` | raw query string | no panic, `limit` always in 1..500 |
| `FuzzContainsNUL` | `internal/adapters/inbound/http` | any bytes / any JSON string | no panic; agrees with the string's own NUL |
| `FuzzCycleCountRequestDecode` | `internal/adapters/inbound/http` | request body | no panic; explicit `null` for `lines` and `cases` is refused |
| `FuzzDecodeStrict` | `internal/adapters/inbound/a2a` | skill request bytes | no panic; accepted only if it is one JSON value |
| `FuzzParseUsableURI` | `internal/adapters/inbound/mcp` | resource URI | accepted URI names a non-empty SKU and rebuilds to itself |

## Other properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestOrderProp` | `internal/domain/allocation` | permutation; independent of input order; forward faces first; smaller usable first within a role |
| `TestOrderForProp` | `internal/domain/allocation` | `Order` with at most one move: the first covering container unit after the forward prefix (reference oracle) |
| `TestSiteMapSupersedesProp` | `internal/domain/allocation` | strict order on (approvedAt, planID); approvedAt stored UTC at microseconds, idempotently |
| `TestPageAfterAdmitsProp` | `internal/domain/reservation` | cursor at row k admits exactly the rows after k in (createdAt, id) order |
| `TestTransferReplayProp` | `internal/domain/transfer` | a saga record is a replay of exactly its own command (any compared field differs -> not a replay) |
| `TestClassificationRulesProp` | `internal/domain/product` | `New` agrees with a rule oracle; canonical tag order; order-independent; rehydrates to itself |
| `TestIncompatibleProp` | `internal/domain/product` | symmetric; unspecified or out-of-range classes never incompatible |
| `TestPackLevelActiveProp` / `TestParseLevelProp` | `internal/domain/packaging` | active exactly on [from, to); exact level names |
| `TestQuantityArithmeticProp` / `TestQuantityConstructorsProp` / `TestValueObjectsProp` | `internal/domain/shared` | int arithmetic laws, Sub never negative, constructors agree with their shapes |
| `TestLPNShapeProp` / `TestHandlingUnitProp` | `internal/domain/container` | LPN regexp vs a naive scan; handling unit oracle |
| `TestCursorRoundTripProp` | `internal/adapters/inbound/http/page` | Decode(Encode(p)) == p |
| `TestPagesConcatenateToTheFullListProp` | `internal/adapters/inbound/http/page` | pages concatenate to the full ordered list, no duplicates or gaps, never over `limit` |
| `TestLimitProp` | `internal/adapters/inbound/http/page` | `limit` accepted exactly on 1..500 |
| `TestIdempotencyKeyShapeProp` | `internal/adapters/inbound/http` | 1..128 printable ASCII valid; too long, empty, control or non-ASCII invalid |

## Not covered, and why

- `TaskCompletedConsumer` (has a dead-letter writer; needs a kafka-go writer fake) and `AnalyticsConsumer.HandleMessage` (lives in an external test package with its own fakes): next pass.
- Projector replay (class C): needs the Postgres-backed projection; integration tests cover it.
- The other use cases (transfer saga, relocation task, containers, holds, overages) are covered by example, BDD and integration tests; the model-based application test covers the reservation service, the one with idempotent replay and lazy expiry.

## Findings

- `parseUsableURI("inventory://usable")` returned the SKU `usable`: the scheme and suffix share the slash. Found by `FuzzParseUsableURI`, fixed with a length check; regression seed is `seed#5` of that target.
- Wave 2: no new bug that needed a code fix. The observations below are behaviour the model had to state explicitly.

## Observations (for the owner; not changed)

- **O1** `StockUnit.Reserve(0)` succeeds and moves an AVAILABLE unit to RESERVED with nothing reserved; `Pick(0)` moves it to PICKED with nothing picked. Not reachable today: the use cases refuse a zero quantity before the aggregate sees it (`validateReserveInput`, allocations are positive). The model draws quantities >= 1 for these two commands (a precondition the API guarantees). A domain-level `ErrZeroQuantity` guard would be a behaviour change of the aggregate.
- **O2** `StockUnit.Pick` does not look at the state: a reservation on a unit that a cycle count marked UNLOCATED can still be confirmed, and the unit leaves UNLOCATED for PICKED/REMOVED. `MarkUnlocated` keeps the reserved quantity, so this is reachable through `ConfirmPick`. Whether a pick should un-lose a unit or be refused is a contract decision (OPEN DECISION); the model pins today's behaviour.
- **O3** `StagedStock.Stow`/`Hold` with a count below 1 return `ErrZeroQuantity` together with `overdraw`/`shortfall` equal to that count (for example -3). Callers stop on the error; the model asserts only `drawn/moved == 0` on that path.
- **O4** `Container.Stow` accepts an empty bin id and then refuses `Break` with `ErrContainerNotStowed`. The use case always passes a parsed `BinId`, so the model draws real bins only.

- cloudevents.Decode tolerates member order and numbers beyond float64 inside `data` (harness-template decision 0003): the SDK failed the envelope, dropped the members after `data` or cut `data` short, so a valid event was rejected as not-a-CloudEvent. `cloudevents_order_test.go` pins it.
