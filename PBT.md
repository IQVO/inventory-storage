# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks), `make fuzz-smoke` (every `Fuzz*`, 10s each).

## Fuzz targets (Go native fuzzing)

| Target | Package | Input | Contract |
|---|---|---|---|
| `FuzzParseScan` | `internal/domain/shared/gs1` | raw scanner string | never panics |
| `FuzzValidLineNo` | `internal/domain/reservation` | any int | agrees with 1..MaxLineNo |
| `FuzzConsumersHandleEventData` | `internal/adapters/inbound/kafka` | a valid CloudEvent envelope, any `data`, any known type | every consumer returns nil, never panics |
| `FuzzConsumersHandleRawMessage` | `internal/adapters/inbound/kafka` | any bytes on the topic | every consumer returns nil, never panics |
| `FuzzDecodeCursor` | `internal/adapters/inbound/http/page` | cursor string | `ErrInvalidCursor` or a position that re-encodes to itself |
| `FuzzLimitAndCursorQuery` | `internal/adapters/inbound/http/page` | raw query string | no panic, `limit` always in 1..500 |
| `FuzzContainsNUL` | `internal/adapters/inbound/http` | any bytes / any JSON string | no panic; agrees with the string's own NUL |
| `FuzzCycleCountRequestDecode` | `internal/adapters/inbound/http` | request body | no panic; explicit `null` for `lines` and `cases` is refused |
| `FuzzDecodeStrict` | `internal/adapters/inbound/a2a` | skill request bytes | no panic; accepted only if it is one JSON value |
| `FuzzParseUsableURI` | `internal/adapters/inbound/mcp` | resource URI | accepted URI names a non-empty SKU and rebuilds to itself |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestReservationLifecycleProp` | `internal/domain/reservation` | only ACTIVE transitions; resolved is terminal; refused transitions change nothing (model-based) |
| `TestStockUnitQuantityInvariantsProp` | `internal/domain/stock` | reserved <= on-hand, no negative quantity, refused ops change nothing, successful ops move exactly the asked quantity, Usable = on-hand - reserved, REMOVED holds nothing |
| `TestCursorRoundTripProp` | `internal/adapters/inbound/http/page` | Decode(Encode(p)) == p |
| `TestPagesConcatenateToTheFullListProp` | `internal/adapters/inbound/http/page` | pages concatenate to the full ordered list, no duplicates or gaps, never over `limit` |
| `TestLimitProp` | `internal/adapters/inbound/http/page` | `limit` accepted exactly on 1..500 |
| `TestIdempotencyKeyShapeProp` | `internal/adapters/inbound/http` | 1..128 printable ASCII valid; too long, empty, control or non-ASCII invalid |

## Not covered, and why

- `TaskCompletedConsumer` (has a dead-letter writer; needs a kafka-go writer fake) and `AnalyticsConsumer.HandleMessage` (lives in an external test package with its own fakes): next pass.
- Transfer saga, relocation and container aggregates: no property yet; covered by example and BDD tests.
- Projector replay: needs the Postgres-backed projection; integration tests cover it.

## Findings

- `parseUsableURI("inventory://usable")` returned the SKU `usable`: the scheme and suffix share the slash. Found by `FuzzParseUsableURI`, fixed with a length check; regression seed is `seed#5` of that target.
