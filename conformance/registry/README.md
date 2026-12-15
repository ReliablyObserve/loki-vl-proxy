# Conformance registry

## Optimization reuse

Run `go run ./test/registry/cmd/regload reuse` from the repository root for a tab-separated inventory.
Filter by helper, caller, family or case, for example
`go run ./test/registry/cmd/regload reuse | grep coveredWindowProbe`.
The final column lists the A/B shapes linked to that case by the `covers` lists in
`bench/ab/shapes.json`. Check the A/B evidence for the actual route, cost and cache outcome.
A case can have no matching benchmark or an open correctness gap.

`optimization-reuse.json` lists one mechanism per package and helper. A use names its family,
direct callers as `file.go#function`, a case ID and a package test. A review names a candidate
or excluded family, case and reason. Move a candidate into uses once implemented and tested.
Conformance rejects unknown cases, missing tests, stale callers and unregistered direct callers
of listed helpers. This is a syntactic Go inventory for each listed package, including closures.
Calls through function variables, other packages and newly introduced helpers require manual review.
Methods sharing a name can produce ambiguous matches. Test presence does not establish a passing run.

The registry is the inventory of everything the proxy must be compatible with, one small
file per item, so it is easy to read, extend and review:

```
conformance/registry/
  loki/endpoints/<id>.yaml       every Loki HTTP endpoint: what it returns, who calls it,
                                 real examples, how the proxy implements it, its edge cases
  loki/errors/status-<code>.yaml  every status the proxy answers: what Loki answers for it (hand-written)
                                 above a generated head
  loki/errors/msg-<id>.yaml      one item per Loki error message (internal/lokierr): template, status,
                                 body shape, routes, place in Loki's check order, recorded rows,
                                 coverage state (generated, never edited)
  loki/payloads/<id>.yaml        response shapes, stats counters, headers, empty forms
  vl/capabilities/<id>.yaml      VictoriaLogs endpoints, pipes, stats functions and version gates,
                                 with how the proxy uses each one
  cases/<track>/<endpoint>/<id>.yaml   edge cases and consumer-specific combinations, each with a
                                 real request and the comparison contract
  schema/case.schema.json        the JSON Schema every case file must match
  state/<track>/<id>.yaml        the state of each item: proven, partial, gap, waived,
                                 not-applicable, with the reason and any owner decision
  generated/                     raw extraction output, refreshed by the sync scripts, never edited
```

Each endpoint file carries a `generated:` block (refreshed automatically) and curated prose
(kept across regeneration): what the endpoint does, which consumers call it and how their
parameter combinations differ (Grafana Explore and Logs Drilldown send different shapes),
real example requests, what VictoriaLogs answers natively, what the proxy must compute
itself and why VictoriaLogs cannot, and the edge cases that prove it.

## Case files are strict YAML

Every file under `cases/` loads through one strict loader (`test/registry`) and must match
`schema/case.schema.json`: one document, string keys only, no duplicate key, no unquoted
timestamp, and only the keys the schema lists. Free text that holds a colon, a backtick, a
bracket or an apostrophe is quoted, and a cluster id made only of digits (or `0e123`-style) is
a quoted string. `python3 scripts/ci/check_conformance.py` runs the check
(`go run ./test/registry/cmd/regload check`); new Python tools read cases through
`registry_io.load_cases()`, which calls the same loader (the older readers still use regular
expressions on the same files). `conformance/reports/census.md` and
`generated/census.json` count every case x mode cell, shape, page and Playwright spec; they
are regenerated with `python3 conformance/scripts/census.py`, and
`census.py --diff OLD.json NEW.json` lists the cells one census lacks. Pull requests do not
commit them: the regenerate bot writes them on main after each merge
(`scripts/ci/generated_files.py`).

## Evidence for a Loki claim

A case states what Loki does and proves it with a recorded Loki answer, an oracle fact, a test
wired to the case that compares with Loki, or Loki's public documentation; it never cites a Loki
source file or line. A case whose claim has none of these yet carries the top-level key
`evidence: needs recording` (the only value the schema accepts); the recording step
lists those cases and removes the key once the answer is recorded.

## Write methods are out of scope

The proxy serves Loki's read API. A state file lists the write methods of an endpoint that
are left out of scope, with the owner decision quoted; every generator judges the endpoint on
its remaining (read) methods and the gate rejects a write method that is neither listed nor
allowed:

```yaml
owner_decision: |
  "do not list write APIs as gap; we will only support delete maybe, not any other." (owner 2026-10-27)
out_of_scope_methods: [DELETE, POST]
```

An endpoint whose every method is listed is `not-applicable` and is left out
of every total, ratio, gap list and ranking. `POST` on a query, label or series endpoint is a
form-encoded read. The delete endpoint stays in scope.

## Deprecated read aliases

The owner excluded five unsupported deprecated read aliases on 2026-10-31:
`/api/prom/label`, `/api/prom/label/{name}/values`, `/api/prom/query`,
`/api/prom/series` and `/api/prom/tail`. Use the corresponding `/loki/api/v1`
routes. These aliases remain in the upstream inventory but contribute to no endpoint total,
gap list or compatibility score. This is a scope decision, not new compatibility evidence.
`/api/prom/rules` and its namespace/group descendants remain in scope for vmalert.

Each excluded alias has `state: not-applicable`, `scope_policy: deprecated-read-alias`,
`out_of_scope_methods: [GET, POST]`, a non-empty `reason` and the dated `owner_decision`.
The gate accepts this policy only for those five exact paths and their GET/POST methods;
it does not relax the write-method rules. The report reader counts these exclusions separately
from the two unsupported push endpoints and optional deletion management. Generators preserve
the curated state files.

The extracted inventory has 35 endpoints: the five deprecated aliases and two push routes
are excluded, leaving 28 in the canonical registry, including deletion management. The PR
quality reader reports the 27 read endpoints separately from that administration route.
Static route coverage includes the namespace/group views of both rules prefixes: their
existing mux subtrees dispatch to `handleRules`, which accepts those two path segments.
Correcting that extraction increases routed endpoints from 23 to 25 without adding runtime
routes or raising any endpoint to `proven`. The native share changes from 6/23 to 6/25 for
the same reason; the accepted baseline reflects this corrected inventory.

An in-scope gap may carry `priority: optional`. It remains in totals and scores, appears
as optional in the coverage map, and ranks after normal and `last` gaps. In particular,
`/loki/api/v1/index/shards` is optional planner compatibility; its absence is not a blocker
for normal pinned Grafana Explore, Logs Drilldown or peer cache lookup.

## Refreshing the generated data

```bash
python3 conformance/scripts/sync_loki.py --version v3.7.7   # Loki API surface: the published HTTP API reference, recorded answers, live probes
python3 conformance/scripts/sync_proxy.py --endpoints conformance/registry/generated/loki/v3.7.7/endpoints.json
python3 conformance/scripts/sync_impl.py --coverage conformance/registry/generated/proxy/coverage.json
python3 conformance/scripts/sync_vl.py                      # VictoriaLogs surface the proxy uses
python3 conformance/scripts/seed_registry.py \
  --endpoints conformance/registry/generated/loki/v3.7.7/endpoints.json \
  --coverage conformance/registry/generated/proxy/coverage.json
python3 conformance/scripts/report.py                       # state and coverage summary
```

`execution` in the generated block is a static approximation: `native_vl` (VictoriaLogs answers
it), `hybrid` (the proxy reshapes or merges a VictoriaLogs answer) or `proxy_side` (the proxy
computes the result). The differential runner confirms it per query shape at runtime in a later
phase; a curated value in the file wins over the generated one.

## Recording a difference from Loki

A case that records a known difference carries a `gap:` block, which
`conformance/scripts/parity_gaps.py` ranks into `conformance/reports/parity-gaps.md`:

```yaml
gap:
  status: open          # open | owner-kept | documented | upstream | fixed
  impact: explore-visible   # explore-visible | drilldown-visible | grafana-datasource | api-only | edge
  effort: S             # S | M | L
  area: 'internal/... (where the fix belongs)'
  loki: 'what Loki answers, stated as behaviour (Loki v3.7.7); evidence is a recorded answer, an oracle fact or a docs URL, never a source line'
  proxy: 'what the proxy does instead'
  planned_test: 'the test that will prove the fix and stay as its regression guard'
  fixed_by: '#703'      # required with status fixed: the PR number (a list when fixed in parts); a commit only where no PR exists
  note: 'optional: when and on which code the difference was measured; a case of a GitHub issue starts it "Reported in issue #N."'
  clusters:             # differential-run clusters (bench/parity) this difference accounts for
    - 0a9f54e0
```

Every cluster in `generated/parity-discovery.json` is claimed by exactly one case: a
cluster the diff marked as a recorded deviation by the case id it names (which must be a
case with status documented, owner-kept, upstream or fixed), every other one by a case's
`gap.clusters`. A fixed case keeps its clusters until the next recorded run no longer
shows them; `parity_gaps.py --prune` (run by the weekly `parity-refresh` workflow) then deletes
the ids a run no longer holds from every case and lists the cases left with none. The conformance
gate fails otherwise.

## Performance acceptance

The owner's rule (2026-10-28): at most 2× Loki in the worst case, close to Loki in general, below
Loki for most queries; up to 2× only where going lower is high effort now. Every item an A/B
shape covers (`bench/ab/shapes.json` `covers`) carries the bound in its own file (not its state
file), in this fixed form:

```yaml
perf:
  max_ratio: 2.0          # the hard bound (at most 2.0): a locked row above it is a regression
  target_ratio: 1.0       # below Loki; a row between 1× and max_ratio needs an effort_exception
  modes: [cold, warm, refresh]
  locked: true            # every row of its shapes measured within max_ratio on the weekly run
  locked_since: '2026-10-27'
  effort_exception: null
```

An exception is two indented one-line keys, `reason` (why going below Loki is high effort now,
quoting the evidence) and `follow_up` (what would bring it below Loki). Locks were seeded from the
daily results of 2026-10-27 (`python3 bench/ab/over2x.py locks seed`) and are added by people
(`over2x.py locks lock <id>`, which refuses an item the latest daily results show above its bound);
the weekly run lists the items ready to lock and never edits the registry. A locked item's rows
above their bound fail the weekly run and are listed in `perf-smoke` (bench/ab/README.md,
"Acceptance tiers and the registry lock"). `scripts/ci/check_conformance.py` fails a malformed
block, a `max_ratio` above 2.0, a covered item without a block, a block on an item nothing covers,
and a locked item that covers a row on `bench/ab/history/over-2x-loki.json`.
`conformance/reports/performance.md` shows each item's lock state and the rows between 1× and 2×.

## Errors: one Loki-shaped layer

A client never sees VictoriaLogs: no VictoriaLogs status, error body, LogsQL fragment,
backend host:port or Go transport and decoder error. Every route answers a failure through
the proxy's single error layer (`writeError` and the status mapping beside it in
`internal/proxy/http_utils.go`) with Loki's status, `errorType` and text: a failed backend
call is 500, a client cancellation 499 and a deadline 504 with Loki's fixed texts
a full queue 429 "too many outstanding requests", a bad query
400 with Loki's wording. A proxy-only status (502, 503, 422, 408) is a leak unless it is a
documented proxy limit listed here whose message names its flag. `loki/errors/status-<code>.yaml`
records when Loki answers each status and the cases that assert it.

`TestErrorLayer_NoVictoriaLogsLeak` (internal/proxy) is the gate: it drives every
client route that reaches VictoriaLogs or the ruler through every backend failure mode
(VictoriaLogs 4xx/5xx and 429, a front proxy's 502/503, refused and reset connections,
timeouts, cancellations, truncated, malformed and oversized bodies) with a fake backend
and asserts Loki's answer. `TestCompat_ErrorLayerLikeLoki` (test/e2e-compat, group core)
repeats the main modes against the stack's VictoriaLogs and compares with Loki.

- A new route, or a new way a route calls the backend, is added to `errLayerRoutes` in the
  gate and answers its failures through the layer; a new failure mode is added to
  `errLayerModes`.
- The cells that still leak are listed in `error-layer-known-leaks.json`, each with the
  `cases/semantics/error-layer-*` cases it fails. The gate skips exactly those (naming the
  case ids) and fails on any other leak, and on a listed leak that is fixed, so the list
  can only shrink. After a fix, regenerate it with
  `ERROR_LAYER_RECORD=conformance/registry/error-layer-known-leaks.json go test -run TestErrorLayer_NoVictoriaLogsLeak ./internal/proxy/`,
  check that only removals show in the diff, and mark a case `fixed` once no cell lists it.
- `scripts/ci/check_conformance.py` holds the list to its `ceiling` (the number of listed
  cell-case pairs), fails when it grows against `origin/main` where the checkout has it,
  and, given the unit results, fails when the gate did not run, failed, or skipped more
  cells than are listed.

## Errors: one item per message, a coverage matrix and two scores

Errors and status codes are held to the standard of answers. `conformance/scripts/error_registry.py` builds,
from the typed messages (`internal/lokierr`), the recorded answers of a real Loki
(`internal/lokierr/testdata/loki_error_answers.jsonl`, replayed by `TestLokiErrorAnswersReplay`) and the
backend-failure gate (`TestErrorLayer_NoVictoriaLogsLeak`):

- `loki/errors/msg-<id>.yaml`: one item per `lokierr` message, and `unmapped-<id>.yaml` for a Loki message no
  constructor renders yet. Each holds the message template with its variable parts, status, error type, body
  shape, the routes Loki answered it on, its place in Loki's order of checks (observed in
  `loki_check_order.jsonl`: requests carrying two errors), the recorded rows, and its coverage state: `matches`,
  `differs`, `documented` (no recorded answer, with the reason and the test that holds it) or
  `recorded-not-comparable`.
- `generated/error-coverage.json` and `docs/error-compatibility-coverage.md`: the matrix of route x error
  kind (parameters, LogQL syntax, LogQL validation, limits, backend failure, methods and routing, tenant,
  cancel and deadline). A cell records whether Loki's answer is recorded, whether the proxy matches it, the
  unit gate that holds it, the end-to-end comparison that asks a live Loki (`TestCompat_ErrorAnswersLikeLoki`,
  one representative row per cell and message) and the known-difference row ids.
- Two scores, held by `baseline.json` (`errors_match_loki`, `error_matrix_coverage`) and shown for the base and
  the pull request in the quality report, which fails on a drop: the share of comparable recorded rows the proxy
  reproduces byte for byte, and the share of matrix cells with a recorded or documented answer, a unit gate and
  an end-to-end comparison.
- `error-coverage-spec.json` is the one hand-written input: how triggers map to error kinds, which routes
  expect which kinds, why a message has no recorded answer, and the stage order of Loki's checks. A new
  message, route or failure mode the file does not classify fails `check_conformance.py`.

`check_conformance.py` fails when a `lokierr` message has no item, an item has neither a recorded answer nor
a documented reason, a generated file is stale, or a matrix cell lost a check it had on the base branch.
After a change that flips rows of `error-layer-known-differences.json`, rerun the generator: the scores follow
the file. `go run ./test/errorrecord -loki <url>` re-records the answers from a running Loki (the
`error-answers-record` workflow runs it weekly and on demand against the pinned Loki and reports changes).
