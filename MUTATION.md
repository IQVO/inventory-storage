# Mutation Testing — internal/domain/...

Tool: [gremlins](https://github.com/go-gremlins/gremlins).

## Command

```sh
gremlins unleash ./internal/domain --workers 1 --timeout-coefficient 30
```

Notes on flags:
- `./internal/domain` (a directory path) is used rather than
  `./internal/domain/...` — gremlins' path argument does not accept the Go
  `...` wildcard; a directory path recurses through its subpackages on its
  own.
- `--workers 1 --timeout-coefficient 30`: the tool's defaults produced
  spurious `TIMED OUT` results on this machine when running with the default
  worker concurrency (mutants finished in ~46ms each, far too fast to be a
  real test timeout — an artifact of parallel workers contending over the
  build cache, not a real slow test). A single worker with a higher timeout
  coefficient eliminated every false timeout; both dry-run and full-run
  confirmed 41/41 mutants are genuinely coverable and completed cleanly in
  ~23s.

## Final results

```
Killed: 41, Lived: 0, Not covered: 0
Timed out: 0, Not viable: 0, Skipped: 0
Test efficacy: 100.00%
Mutator coverage: 100.00%
```

## Survived mutants triaged

One mutant survived the first run and was chased (not left as "acceptable" —
see below); the final run above reflects the fix.

- **`CONDITIONALS_BOUNDARY` at `internal/domain/shared/quantity.go:36`**
  (`if result < 0` mutated to `if result <= 0`). This revealed a genuine gap:
  no test in the `shared` package itself exercised `Quantity.Sub` with an
  exactly-zero result (e.g. a full release: `5 - 5 = 0`, which must succeed,
  not error). Cross-package tests in `domain/stock`
  (`TestStockUnit_ReleaseReservation_ReturnsToUsable`) happen to exercise
  this same boundary and would have caught a real regression, but gremlins
  (run without `-i`/`--integration`) only runs each mutated package's own
  test suite, so that cross-package coverage doesn't count for `shared`.
  Fixed by adding `TestQuantity_Sub_ResultExactlyZero_Succeeds` directly in
  `internal/domain/shared/quantity_test.go`. No source change was needed —
  this was a test-coverage gap, not a code defect.

No mutants were left unaddressed as "equivalent" or "not worth chasing" —
every mutant in this run now has a killing test.

## Mutation on every PR: one gremlins run per class-A package (wave 2)

The `mutation-fast` CI job and `make mutation` now loop over every domain package that holds a
stateful aggregate (class A in `PBT.md` "Model-based coverage"), one `gremlins unleash <pkg>` each, so a
weak package cannot hide behind a strong one:

```sh
for p in ./internal/domain/stock ./internal/domain/reservation ./internal/domain/container \
         ./internal/domain/location ./internal/domain/transfer ./internal/domain/relocation; do
  gremlins unleash "$p" || exit 1
done
```

Thresholds are unchanged (`.gremlins.yaml`: efficacy 99, mutant-coverage 99, plain numbers). The job
timeout went from 15 to 30 minutes. The class-B/D packages (`allocation`, `packaging`, `product`,
`shared`) stay in the weekly exhaustive `mutation` job (`./internal/domain`).

Measured locally with gremlins v0.6.0 and the repo's `.gremlins.yaml`, private `GOCACHE`,
`go clean -testcache` before each run. "Before" = `origin/develop` (wave 1), "after" = this branch with the
model-based tests.

| Package | Before: killed / lived / not covered, efficacy, mutant coverage | After |
|---|---|---|
| `internal/domain/stock` | 90 / 0 / 0, 100.00%, 100.00% | 90 / 0 / 0, 100.00%, 100.00% |
| `internal/domain/reservation` | 12 / 0 / 0, 100.00%, 100.00% | 12 / 0 / 0, 100.00%, 100.00% |
| `internal/domain/container` | 39 / 0 / 0, 100.00%, 100.00% | 39 / 0 / 0, 100.00%, 100.00% |
| `internal/domain/location` | 19 / 0 / 0, 100.00%, 100.00% | 19 / 0 / 0, 100.00%, 100.00% |
| `internal/domain/transfer` | 46 / 0 / 0, 100.00%, 100.00% | 46 / 0 / 0, 100.00%, 100.00% |
| `internal/domain/relocation` | 32 / 0 / 0, 100.00%, 100.00% | 32 / 0 / 0, 100.00%, 100.00% |

Every package already met the gate, so none had to be left out of the loop and no equivalent mutant is
listed. gremlins' operator set is small (boundary, negation, arithmetic, increment); the model tests were
additionally checked against 28 hand mutations of guards gremlins does not generate (a dropped clause, a
widened set, a reversed sort, a skipped rollback), each one caught (see `PBT.md`).
