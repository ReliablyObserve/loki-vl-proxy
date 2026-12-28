# Repository working rules

## No AGPL code in the repository (hard rule)

Grafana Loki is AGPL-3.0. No AGPL code is added to, copied into or adapted in
this repository: not in product code, and not in tests, scripts, benchmarks or
generators either. Loki is used only as a test comparison.

- Loki's packages are imported only by the test-only oracle modules under
  `test/oracle/loki`, which have their own `go.mod` and are never built into the
  proxy or anything the project ships. They run Loki on test inputs and record
  its answers.
- Recorded answers are data and may be committed (for example
  `internal/proxy/testdata/step_align_loki_answers.jsonl.gz`). Loki's source is
  not: never paste, transcribe or port a Loki function, test helper or
  reference model. Write the proxy's code from the behaviour (the HTTP API,
  recorded answers, observed responses) and compare it with Loki through an
  oracle.
- A person or an agent may read Loki's source to check how a function is
  realised and that our approach does not drift too far from it. Reading is
  allowed, copying is not. Implement it differently, and write down only the
  behaviour that was learned (a description of what the code does, no code and
  no pasted identifiers) for whoever implements it. Nothing read there reaches
  the repository: not in code, comments, tests, test names, registry rows,
  pull request text or commit messages. The similarity scan below stays the
  check that nothing was copied, and a file that fails it is rewritten, never
  allowlisted.
- Evidence for a Loki behaviour is never a source file or line (no
  `pkg/...go:123` in code comments, tests, registry rows or docs). Cite a
  recorded Loki answer (`test/oracle/loki` facts, `internal/lokierr/testdata`,
  `internal/proxy/testdata/*loki*`, the plan corpus recordings), a test that
  compares with Loki, a registry case id, or Loki's public documentation
  (grafana.com/docs/loki URL, flag or config reference). A registry case whose
  claim has none of these carries `evidence: needs recording` until the answer
  is recorded.
- The gates:
  - `TestProductModuleHasNoOracleDependency`: the proxy's `go.mod` and `go.sum`
    never name `github.com/grafana/loki`.
  - The release workflow's SBOM check, which fails if a published SBOM names
    `grafana/loki`.
  - The similarity scan in the PR quality gate (`test/oracle/loki similar`:
    50-token runs against Loki's `pkg/`, tests included). A file that shares a
    run fails the gate. `test/oracle/loki/similarity-allowlist.json` holds
    reviewed exceptions for API names only (such as the template function
    names a query may call), never code. Its limits are never raised to make a
    pull request pass.
- No generator, script or workflow reads Loki's source (the reading allowed
  above is a person's or an agent's, for checking an idea, never automated).
  The registry's Loki surface comes from Loki's public documentation (the HTTP API reference and
  the LogQL pages: `conformance/scripts/sync_loki.py`, `sync_ast.py`), Loki's
  recorded answers and live probes, and is held to Loki by checks that ask Loki
  itself: `TestLogQLSurfaceMatchesLokiParser` (every documented construct
  parses with Loki's parser, daily in `query-corpus.yaml`) and
  `sync_loki.py --record-live` (every route and method against the stack's
  Loki, weekly in `parity-refresh.yaml`). The parity corpus takes its Loki queries
  from the published query documentation, never from Loki's test files. The one
  exception is inside the test-only oracle module and awaits the owner's
  decision: the similarity scan above fingerprints Loki's `pkg/` to detect
  copies. Add no other.

### Expected answers come from Loki, recorded (hard rule)

A test that compares the proxy with Loki takes Loki's answer from Loki: the engine oracle (`test/oracle/loki
engine`: Loki's query engine, request parser and encoder over an in-memory store; `unaligned` runs a range at its
own bounds) or the pipeline oracle (`process`), recorded under `internal/proxy/testdata/loki_engine/` and replayed
by default.

- Use the helpers in `internal/proxy/loki_engine_record_test.go`: `lokiEngineAnswers` (a batch of data sets),
  `lokiEngineAnswerOf` (one request where the test needs it), `lokiProcessAnswers` (pipeline verdicts per line),
  `lokiPushdownMatrix`. Every answer is keyed by a digest of its data (streams in a canonical order) and request:
  a changed generator or request finds no answer and asks to record again.
- Build the proxy of a comparison in `internal/proxy` with `lokiComparisonConfig`: the defaults of the binary's flags.
  A comparison on other settings names `LabelStyle` and `MetadataFieldMode` and says why it needs them;
  `TestLokiComparisonsNameTheirProfile` fails otherwise. `testdata/loki_comparison_profiles.json` lists the older
  ones and only shrinks.
- Record with `GOMODCACHE=<a clean module cache> LVP_RUN_ORACLES=1 go test -count=1 -run <tests> ./internal/proxy/`,
  in full mode (not `-short`), so the inline recordings hold the keys of both modes; then replay both modes.
- Generated test data must be deterministic: never take an order from a map (sort keys before a seeded shuffle;
  `keepRows` once wrote JSON keys in map order and no recording could match it).
- Recordings come from one machine. A fused multiply-add can change the last bit between architectures, so
  compare finite values with a relative tolerance (`sameQuantile`, 1e-9 sums), NaN and the infinities exactly.
- Where a test must evaluate an expected answer itself (a fuzz target, deciding where a ranking ties), the
  evaluator is written from LogQL's documented meaning, never from Loki's code, and a test holds it to recorded
  answers over the domain it is used on (`TestTopKReferenceMatchesRecordedLoki`,
  `TestVectorFoldReferenceMatchesRecordedLoki`, `TestUnwrapWindowReferenceMatchesRecordedLoki`, ...).
- Loki's engine makes random choices (the series a pipeline error names, the series kept at a topk or bottomk tie,
  the order of a float sum). A recorded differential never accepts one by matching text: the metric differential
  records, per request, Loki's first failing step and one complete wire answer per series it names there, Loki's
  answer to a ranking's operand (the ranking read from the plan), and per point the values another float order gives,
  and accepts a run only when it equals one of those answers or values to the byte or digit, or a tie the operand proves
  (`internal/querycorpus/loki_random_choice_test.go`). Its classes must not depend on which answer the recording
  holds; a new differential reuses those helpers.
- Ingest-time values Loki adds (`service_name` from `app`, `detected_level` as structured metadata) are written
  into the recorded data explicitly, as Loki's documented ingest gives them.
- Loki's ingest-time `detected_level` has no oracle (the engine has no ingest): its answers are recorded from a real
  Loki by pushing each row of `internal/proxy/testdata/detected_level_golden.json` as its own stream
  (`TestCompat_DetectedLevelGoldenMatchesLoki`, test/e2e-compat). The rows are our own generated inputs. Record
  them again on every Loki pin bump and whenever rows are added, on a fresh stack:
  `LVP_RECORD_DETECTED_LEVEL_GOLDEN=1 go test -tags e2e -count=1 -run '^TestCompat_DetectedLevelGoldenMatchesLoki$' ./test/e2e-compat/`
  (it rewrites the table and its evidence file, `detected_level_golden_loki.json`). Without the variable it checks
  about 200 rows (every category) against the stack's Loki, about 200 streams per run;
  `LVP_DETECTED_LEVEL_GOLDEN_FULL=1` checks every row.

## Loki difference registry and query matrix

Every difference discovered between the proxy and Loki must enter the existing
conformance registry and the typed query matrix before it is considered covered.
Use `conformance/registry/cases/` for the gap and Loki evidence,
`test/e2e-compat/query-semantics-matrix.json` for the query contract, and
`test/e2e-compat/query-semantics-operations.json` for its operation and depth
path. Link the registry ID, matrix case and focused differential test so CI
reports the same behavior from one catalog. Extend existing fixtures and
harnesses; do not create a parallel registry or test suite.

A case that needs several queries in the plan corpus lists them under
`corpus.dimensions.shapes` (`- query: '...'` per row) in its case file: the
corpus walker reads every `query` key of a case, so each shape becomes a corpus
row the shadows, the oracles and the route-parity digests see. Use it for the
spellings or nestings of one difference (for example
`semantics/stddev-stdvar-nested-or-binary`); a different difference gets its
own case.

A case whose request is a query Loki refuses (a parse or validation error) is
an HTTP request like any other, so the verifier compares the proxy's answer with
Loki's, but it is not a corpus row (a corpus row is a query that runs). Say so in
the compare block: `compare.values.status: 400` (any 4xx) with `fields` naming
only `status` and an error facet (`error_text`, `error`, `message` or
`errorType`). The corpus walker then leaves out the query of that case's
`request`; a case without `values.status`, or one that also compares data, keeps
its row (`internal/querycorpus/plancorpus`).

- Record the actual ingest path, query stages, response encoding, tenant and
  time window that expose the difference. A passing variant with a different
  ingest path does not close the original gap.
- Compare complete Loki and proxy answers for correctness, including labels,
  line content, timestamps, metadata categories and expected errors as relevant.
  Keep availability-only checks and `known_deviation` cases visibly open.
- Fix each difference at the layer that can preserve its required information,
  then retain a regression test and pinned-Loki proof in CI. Close the registry
  gap only after those checks pass; document any still-open axes explicitly.
- Reuse matrix cases for later performance scenarios by case ID. Keep visual
  proof in its existing separate harness and add a PR-specific capture when the
  behavior changes what Grafana or Drilldown shows.

### A fixed issue stays a conformance case (hard rule)

A registry row alone guards nothing: no CI job runs a case's request by itself
(the case query feeds the plan corpus; the case verifier runs daily). What holds
a fixed issue is the test wired to its case. So a pull request that says
`Closes #N` (or `Fixes #N`) also:

- adds or updates a case under `conformance/registry/cases/` with the issue's
  exact request (query, range, step, headers and flags, cleaned of private
  names), and a `gap` block with `status: fixed`, `fixed_by: "#<this PR>"` and a
  `note` that starts `Reported in issue #N.`; the issue's other spellings go
  under `corpus.dimensions.shapes`. `fixed_by` is always the pull request number
  (`#1234`, a list for an issue fixed in parts), never "this change", a branch
  or "pending";
- wires that case (`// conformance: <case id>`) to a test that runs in CI on
  every pull request and compares with Loki: a recorded Loki differential in
  `internal/querycorpus` or `internal/proxy` for synthetic data (never an
  empty-versus-empty live check), or an e2e-compat group against real Loki and
  VictoriaLogs (`vl-pinned` and the version matrix when the VictoriaLogs version
  matters). Security, chart, CI and docs issues use the unit, `test/helm`,
  `test/ciworkflows` or e2e-fleet test that fits, with `consumer: operator` and
  `loki: 'n/a (...)'`. A new test must fail with the fix reverted; say so in the
  pull request;
- for a latency issue, adds the issue's query and range as a shape in
  `bench/ab/shapes.json` whose `covers` names the case, so the A/B gate fails on
  a slowdown, or holds it with a VictoriaLogs call-budget test where calls, not
  time, are the guard.

An issue closed without a fix (a question, a duplicate, superseded) needs no
case; say why in the closing comment.

## Errors are covered like answers

Every Loki error message is a registry item, every route x error kind is a cell of the generated matrix
(`docs/error-compatibility-coverage.md`), and both are checked against recorded Loki answers: the unit replay
(`TestLokiErrorAnswersReplay`) and the end-to-end comparison (`TestCompat_ErrorAnswersLikeLoki`).

- A pull request that flips rows of `conformance/registry/error-layer-known-differences.json`, adds a `lokierr`
  message, a gate route or failure mode, or records a new row reruns `python3 conformance/scripts/error_registry.py`
  and commits what it writes. The scores (errors that match Loki, matrix coverage) may not drop; the quality report
  shows them and the conformance gate fails on a stale file.
- A new `lokierr` message, error-layer gate route or failure mode needs an entry in
  `conformance/registry/error-coverage-spec.json` (its stage in Loki's order of checks, the route or kind it belongs
  to, or the reason and test when Loki cannot be asked), or the conformance gate fails.
- Record new answers with `go run ./test/errorrecord` against a running Loki; add rows by hand, never edit a recorded answer.
- A request whose answer depends on the Loki process (the same image and configuration answer differently from one
  process to the next and keep their answer for the life of the process: DELETE and other wrong-method requests,
  405 or 404) keeps every answer Loki was recorded giving it: `loki` is the answer the proxy gives, `loki_also` the
  others, copied from a recording run, and `varies` names the probe run and how often each answer came. The
  re-record and the e2e comparison accept any recorded answer, and a third answer is still a change. A row whose
  answer moves with time or data is not one of these: move its window or record it from a Loki that serves data.
- The translator's, the plan's and the proxy's own wording never reaches a client. A query that passed validation and
  that the translation, plan or evaluation then fails is answered through `p.fail` with a typed error built from typed
  facts (`internal/proxy/error_refusals.go`): Loki's message where Loki rejects the query and the AST or request gives
  its inputs (`withoutUnwrapError`, `timestampParamError`, `bareMetricRefusal`); Loki's syntax error without a position
  where Loki's own carries one only the parser has (`unplacedSyntaxError`); and Loki's fixed `500 Internal Server
  Error` where Loki accepts the query and the proxy cannot serve it yet (`notServed(construct, cause)`, the construct
  and cause in the log line only, a registry case holding the gap open). A VictoriaLogs refusal of the LogsQL or an
  argument the proxy wrote is the proxy's defect, typed where it is classified (`planDefect`): Loki's `500 Internal
  Server Error`, counted in `loki_vl_proxy_plan_defects_total`, the route and the LogsQL hash in the log line; never a
  client `400`. Never classify a failure from its text:
  `queryRefusal` reads the failure's type, and offsets use `offsetError`. `TestErrorLayerSites` holds each file's count
  of free-text sites (no file may gain one) and `TestClientErrorTextsCarryNoInternalWording` the words of the sites left.

### Limits go through the limit resolver

Every bound the proxy holds a request to is a limits registry entry (`internal/config/limits.go`: flag, Helm value,
per-tenant key where the others have one, Loki's answer, metric) and is checked through the limit resolver
(`internal/proxy/limit_resolver.go`): a check site measures and calls `requestBoundsFrom(ctx).Check(id, measured)` (or,
on a per-sample path, compares with a value resolved once and calls `limitExceeded` on the failing branch), with an
`internal/limitspec` ID. The resolver knows the bound's value for the request (the flag or the tenant's override,
resolved once per request) and its answer: where Loki answers 200, the operation's lower-memory strategy first (the
matched-only read of a binary operand), then Loki's 400 `limit reached while evaluating the query` as a last resort
recorded as a documented difference; every answer and fallback is counted in `loki_vl_proxy_limit_hits_total`. Never
add an inline bound, a `fmt.Errorf` limit text or a local fallback branch on a limit error: `TestLimitSites` holds the
limit decisions left outside the resolver (`conformance/registry/limit-sites.json`: limit answers built outside it,
comparisons with a literal of 64 or more or a limit-named constant, local fallback branches) to counts that may only
fall (`LVP_LIMIT_SITES_UPDATE=1` rewrites the file after a fall), and fails when a resolver bound has no check site.

### Error answers are proved like data, performance and visuals (hard rule)

Every pull request proves the error answers of the query shapes it touches the way it proves their data, performance
and Grafana view: status, errorType and text equal Loki's, including runtime errors (a parser's pipeline error, an
unwrap conversion error, a limit) and every wrapper Loki keeps an error through (`sort`, `sort_desc`, `topk`,
`bottomk`, `label_replace`, binary operations including a scalar operand, `and`/`or`/`unless`, nested aggregations,
`offset`). Whether a query must answer an error is decided from the parsed query, never from a list of text shapes: a
shape list misses wrappers, as `sort(rate({…} | json [1m]))` did, which answered 200 where Loki answers 400
`pipeline error: 'JSONParserErr'`. The pull request body has an "Error answers" section next to "Performance" and
"Visual evidence" (rows added or changed, base vs head vs Loki, wrapper variants checked), the stack checks compare
error answers live like data, and an error difference blocks a merge like a data difference.

## Fail fast like Loki (hard rule)

A query Loki rejects quickly (a parse error, a validation error, a limit) the proxy rejects just as early: at the first
parse or validation step of the route, before the response cache lookup, the query plan, the translation, response key
fences, fan-out or any request to VictoriaLogs. The status, `errorType` and error text are Loki's, recorded with the
Loki oracle (`test/oracle/loki`, API only).

- Parsers and validators terminate quickly with bounded memory on any input. A termination fuzz target (a time and an
  allocation bound per input) runs in fuzz-smoke; every parser or validator change adds its seeds.
- Route order is validate, then cache, then plan. When a route validates after its cache, fix the order instead of
  adding another response key fence.
- Record Loki's answers for the inputs a change touches (acceptance and error text), and test the rejection both at
  the parser and through the HTTP route (no upstream call is made for a rejected query).
- A pull request that touches parsing or validation says in its body that rejected inputs still fail before any other
  work.

## Response key fences read every spelling the parser reads

A response key fence (`responseKeyFences`, `internal/proxy/response_key_fences.go`) is a text screen: it adds a version
constant to a response cache key when the query holds the construct a fix changed, so an answer cached before the fix
is not served. The parser reads more spellings than the lower case, single-space form clients usually send: every
keyword and function name in any case (`| KEEP`, `TOPK(`, `Sum by`), letters that lower case to ASCII ones (U+212A,
U+0130), `#` comments between tokens (a quote in a comment opens no string), names of any Unicode letters, and a
name that is one character starting no token (a control character, `$&;?\~`, a char literal, a non-ASCII character
that is no letter), which Loki's lexer and the parser read as a label name after another filter of a stage.

- A screen that meets a candidate it does not fence (the ip() screen: an `ip(` after an `=` whose name it does not
  read) decides from the memoised parsed tree (`sharedLogQLExpr`) instead of growing another text rule; queries with
  no candidate never parse there.

- A new or changed fence screen reads those spellings, allocates nothing, and keeps firing for every spelling its
  older form fired for (so no key of the fleet's caches becomes unreachable). The shared readers are in
  `internal/proxy/response_key_fence_text.go`.
- Register a new fence in `responseKeyFences` (and a public wrapper), then in `response_key_fence_parser_test.go`: its
  construct in `fenceFacts` and `fenceWants`, its name in `fenceFires`, a row per spelling class in
  `TestResponseKeyFencesFireOnTheSpellingsTheParserReads`, and for a pure text screen an entry in `fenceScreens` with a
  frozen reference of its first form in `response_key_fence_reference_test.go`.
  `FuzzResponseKeyFencesMatchParsedTree` (fuzz-smoke) then checks the screen against the parsed tree and the keys its
  older form wrote; an unchecked fence is unfinished.
- The key, the fences and every handler read the request rewrite's text (`lowercaseQueryKeywords`,
  `requestQueryText`): keywords in lower case, no comments or logfmt flags, and for a query the validation accepts the
  metric calls and parentheses in one spelling (`logql.CanonicalSpelling`). A new test or harness that models what a
  handler reads takes `proxy.RequestQueryText(q)` (the corpus shadow, route parity, predicate parity and grammar
  sweep do) rather than a copy of the rewrite.

## Cache semantic layers

Keep the proxy's Loki-facing cache and VictoriaLogs-facing backend cache
logically separate. Loki API responses and LogQL-derived fragments have a
different contract from VL API responses and backend-result fragments.

- Use distinct versioned key namespaces, typed payloads and explicit conversion
  between layers. Never decode a backend payload as a Loki response or reuse a
  Loki response as a backend result.
- Keep each layer's admission, completeness, freshness, expiry, coalescing and
  invalidation rules explicit. Preserve tenant/auth/backend scope and the
  relevant parser/profile, time bounds, step phase, ordering and limits.
- Both layers may share bounded RAM pools, an SSD engine or files, codecs,
  allocation pools and peer transport. Sharing physical resources does not
  merge semantic identities or validity rules.
- Account for semantic layers separately and enforce aggregate physical
  budgets. One layer's hit is not another layer's hit. Purging one layer does
  not prove another was invalidated; deletion/security revocation must cover
  all affected layers, replicas and in-flight writes explicitly.
- Resource statistics must distinguish each layer's occupancy, read/write
  bytes and rates, hits/misses, admissions/rejections and evictions. Keep
  logical RAM/encoded SSD bytes separate from process RSS, file high-water
  and physical device throughput or IOPS.
- Shared allocation policies require hard total bounds, explicit per-layer
  minimum/maximum allocations and bounded borrowing. Adaptive policies must
  preserve those bounds, avoid starvation and use bounded adjustment with
  hysteresis rather than reacting to every request.
- Support separate layer directories/mounts. When paths share a filesystem,
  enforce both layer limits and a shared physical budget with free-space
  headroom, including file/index overhead and temporary compaction space.
  Logical record eviction alone does not bound a bbolt file's physical size.
- Byte or percentage settings must resolve against finite operator budgets
  and effective container/host limits. Auto mode may adjust target shares,
  never bypass hard ceilings. Include auxiliary caches and reserved in-flight
  cache work in RAM accounting; a payload limit is not a process RSS limit.
- Runtime configuration, Helm values and generated references must agree on
  defaults, precedence and validation. Do not expose a setting until its
  enforcement works; test shared/separate mounts, invalid budgets and pressure.
- Tests must prove key/payload isolation across layers. Benchmarks distinguish
  proxy Loki-facing cache, proxy VL-facing cache and the reference Loki
  server's own caches. A disabled cache is not a measured lookup miss.

See [Architecture](docs/architecture.md#cache-semantic-layers-and-storage-tiers)
for the distinction between semantic layers and physical storage tiers.

### Failed answers: one join, held by class

Identical read requests in flight share one run (the request flights in
`internal/proxy/error_flights.go`, at the response cache middleware); a failed
answer is held only for its class's TTL (`cache.Policy`). Keep it that way:

- A new failure type is classified in `failureClassOf` by its Go type or its
  `lokierr` message, never by its text; an unclassified failure is never held.
- The query plan says which classes a request can fail in
  (`queryplan.Plan.Failures`); a new construct whose evaluation can fail on the
  data (a parser error, a conversion) extends it.
- Never hold or share the client's own cancellation or deadline, the proxy's
  own queue or load shedding, credentials failures or a proxy defect, and never
  hand a follower its leader's cancellation: a live follower starts again. The
  one proxy defect that is held is VictoriaLogs' refusal of the text the proxy
  wrote, given before any data is read (`isVLRefusalMessage`, class
  `vl_refusal`): it is the same every time on the same release, so it is held
  long, keyed by the VictoriaLogs release and the configuration epoch.
- A VictoriaLogs refusal the running release decides from the text is
  predicted before the call (`logsql.PredictRefusal`, at `vlGetInner`,
  `vlPostSend` and the native tail call) and answered as VictoriaLogs' own
  refusal, so callers keep one route for both. A new rule needs: a row in
  `internal/logsql/refusalcases` (with a row it must not fire on), a
  `vl/capabilities/` item, and a pass of `TestVLRefusalPredictionMatchesVictoriaLogs`
  (`LVP_RUN_ORACLES=1`) on v1.49.0 and the newest release. A rule never fires on
  a pipe it does not know or a text the parser does not read, and nothing but a
  crash guard fires before the release is detected.
- Every input that turns an optimisation or a behaviour on or off is a gate of
  the one table in `internal/capability/gates.go` (`capability` = a feature
  used when present, unknown is off; `safety` = a crash or wrong-answer guard,
  unknown is guarded, never probed; `behaviour` = how VictoriaLogs answers,
  unknown is undecided). Code asks a `capability.Set` (`p.caps.Backend()`,
  `Layer.For(ctx)`); nothing else compares release strings or keeps a version
  field. A new gate is a table row, a `vl/capabilities/` item named by its
  `Registry`, a row of the table test, and, when it has a probe, a pass of
  `TestProbesCrashSafe` (`LVP_RUN_ORACLES=1`) on v1.49.0 and the newest
  release; `docs/reference/capability-gates.md` is regenerated
  (`go run ./cmd/configdoc`). Only a version that names VictoriaLogs counts as
  its release, the lowest release seen in the window decides, and an outage
  never flips a gate. A release the operator names (`-backend-version-url`,
  `-backend-version`) enables only the gates a probe confirms; a probed gate
  never gains release lines or flavours without revisiting that proof
  (`TestProbedGatesProveTheirRelease`). Cross-replica keys carry
  `Set.Digest()`, never a per-process counter.
- Only a failure a peer would pay a VictoriaLogs call for, held 30 s or more,
  is pushed to peers (the peer cache's everywhere class); its peer key carries
  the build, the VictoriaLogs release and the routing digest, never a
  per-process counter.

## Progress and completion summaries

Before opening each pull request, give the owner a Polish summary of its
scope, main-versus-PR changes, executed checks and measurements, remaining
gaps and review readiness. Distinguish measured results from expectations.
Code, documentation and pull request text remain in English.

After each corrective push, update the existing PR summary with the fix,
new or corrected verification results, exact measured revisions and remaining
blockers. Keep historical measurements labelled with their original scope;
do not imply that a new commit has passed checks or measurements not yet run.

At the end of the work, provide a second summary with the delivered outcome,
evidence links, unfinished work, playground state and any processes still
running. Never describe an unfinished check as passed or imply that no work
is running without checking. These summaries do not add an approval gate.

## Cache change evidence in pull requests

Every PR that changes cache behavior must put a readable **main versus PR**
matrix in its PR summary, with links to retained, reproducible evidence.

- Identify measured base/candidate commits, dataset, versions, budgets, node
  count, replication factor, Tier0 state and priming. Preserve the actual
  measured source identities after a rebase; label older results historical.
- Compare relevant cold, exact-repeat, shifted-window, refresh, disk-restart,
  peer-loss and pressure cases. Mark every untested relevant state explicitly;
  do not present exact-repeat results as proof of moving-window or fleet reuse.
- Report answer parity/errors, p50/p95, VL request counts/ranges/body bytes and
  peer requests. Give hit/lookup counts and exclusions by Loki/VL semantic
  layer and physical tier; a bypass is not a cache miss or a zero-percent hit
  rate. Keep reference Loki's own caches separate.
- Include proxy CPU with its measurement scope, per-operation allocation,
  retained logical RAM/SSD occupancy, process RSS, encoded disk traffic and
  evictions/rejections. Report VL-server CPU/RSS separately when attributable.
  Distinguish process-counter deltas from per-query CPU, lifetime RSS peaks
  from simultaneous fleet peaks, and file length from physical IOPS/throughput.
- Show the costs as well as gains: cold-admission overhead, memory retained,
  regressions, unchanged cases and measurement uncertainty. Use "not measured"
  or "not applicable" with a reason instead of an invented zero. Report
  delayed priming/background work separately from measured-request work.
- Explain which work is avoided and where reuse still stops. State effects on
  freshness, completeness, tenant/auth isolation, placement, resource bounds
  and invalidation; do not infer new guarantees from a higher hit ratio.

Infrastructure, release metadata and documentation changes may mark this matrix
not applicable with their scope reason; they must not claim runtime savings.

## Research every optimization independently (hard rule)

Before designing or extending an optimization, including planner, routing and lowering work,
review relevant Loki source for ideas, compare competing systems and look for papers and
white papers. Check the terms for the exact version and material before access or use.
Use only lawfully accessible material. Respect access controls, confidentiality and usage
restrictions. Record unavailable sources and searches that found no relevant results.

Review copyright, license and notice obligations, patent risks and compatibility with
this project's Apache-2.0 distribution. Prefer the lowest-risk independent approach.
Exclude uncertain material. If the approach itself raises unresolved rights questions,
choose a safe alternative or obtain qualified legal review before proceeding.

Use external work for behavioral insight only. Never copy, translate, port or adapt external
code, tests, pseudocode, diagrams or text, even from permissively licensed examples.
Pass on only independently described behavior and testable hypotheses, without source
identifiers or implementation details. Design from public contracts, observed responses
and our own measurements. Verify independently with the existing oracles, benchmarks and
similarity checks. A clean scan alone cannot establish provenance or legal clearance.

## Review every optimization for reuse (hard rule)

Before changing performance, identify the unit of work saved. Search the code, conformance cases and
`conformance/registry/optimization-reuse.json` for existing implementations. Check other query families,
API endpoints, planner routes, lowering targets and legacy fallbacks for the same opportunity. Prefer one
implementation where the semantics agree. Record why a separate implementation or an exclusion is necessary.

For every new or changed optimization, register the mechanism, consumers, cases and executable tests.
List plausible candidates and exclusions with reasons. Run `go run ./test/registry/cmd/regload reuse`
and check the direct callers. Review indirect calls and unregistered mechanisms manually. Revisit affected
entries whenever a planner or lowering change moves traffic. A source link is not evidence of a runtime hit.

Show the affected shapes and an unaffected control in the PR. Compare base, branch and the relevant
reference on identical inputs. Separate cold, repeat and moved windows, route and lowering on/off.
Report actual hits, misses, partial reuse, bypass reasons, backend calls and bytes, latency, CPU and memory
where applicable. Include adverse data distributions. Mark missing evidence explicitly. Never extrapolate
a win on one shape to another. Keep the existing performance and correctness gates.

Before sharing results, prove values, ordering, labels, status, complete errors, tenant limits through
the shared resolver, expiry, invalidation and fallback. Include restart and peer isolation for shared caches.
Keep eligibility in the evaluator when only runtime can prove completeness. A planner decision or sampled
hint alone cannot authorize reuse.

## Cache reuse on every layer, proven in every pull request (hard rule)

Every request reuses what an earlier request already computed, on each cache semantic layer above, across the fleet's
tiers (memory, disk, peers):

- the **Loki-facing layer**: the Loki API answer and LogQL-derived fragments;
- the **VictoriaLogs-facing layer**: every VictoriaLogs read a request makes — raw answers per call, stats_query_range
  buckets (the stats extent cache), proof and probe reads, metadata scans, field and value listings — keyed by the
  LogsQL, tenant scope and capability epoch;
- the **proxy's own work**: results the proxy computes itself (parse and plan, translation, proxy-evaluated operators
  such as window merges, binary and ranking steps, proof verdicts, label inventories) are cached where recomputing
  them costs measurable time, under their own versioned keys.

A pull request that adds or changes a VictoriaLogs read, a proxy-evaluated step or a response path, not only one that
changes cache behavior, proves the reuse with a test and a performance table in its Performance section, per query
structure it touches on both sides (the Loki query shapes, e.g. log query, range metric, instant, binary, ranking,
metadata route; and the VictoriaLogs query structures they send, e.g. query, stats_query_range buckets, stats_query,
hits, field values):

- a repeat of the request makes no VictoriaLogs call and repeats no proxy computation the cache holds;
- a refresh moved forward asks VictoriaLogs only for the new buckets or pieces;
- another request shape that needs the same read or the same intermediate result reuses it;
- the cached answer equals the uncached one byte for byte, and a fenced change never serves an older answer;
- the numbers, per layer: hits and lookups, VictoriaLogs calls and bytes, proxy CPU and allocations per request, latency,
  for cold, repeat and refresh.

A new read or computation that is not cached when it could be is a performance regression. The daily performance report
and the weekly full run measure reuse per query structure and per layer (hit ratio per tier, VictoriaLogs calls and
bytes, proxy CPU per repeat and refresh, peer fill) and turn red when it drops, like a latency regression; the per-case
verifier repeats each case and reports a repeat that differs or calls VictoriaLogs again.

Reuse is measured per request, and as two repeats. The daily runs start the proxies with `-debug-vl-calls-header`, so a
request's VictoriaLogs calls are its own count (`X-Loki-VL-Backend-Calls`), never the process-wide metrics' delta, which
holds the proxy's background calls (health probes, inventory refreshes) and other clients; a report that cannot say which
source counted a number does not publish it as an improvement. The perf smoke asks an exact repeat (the same request
twice at a settled window, 0 calls expected) apart from the repeat that moves the window (judged by the bytes it reads).
In the unit tests, `TestPlanRouteParity` counts every plan-corpus run's calls from the same header, cold and on the
exact repeat, per request profile and construct (`vl_calls` in `conformance/registry/query-plan.json`), and digests
every request each run sends: a change that adds a call fails, and one that moves a request fails until it is
recorded with `LVP_QUERY_PLAN_UPDATE=1` and explained in the PR.

## Fleet scale

Design every change for tens of proxy replicas, a much larger VictoriaLogs
cluster and far more concurrent clients than the test stacks, with limits that
operators may raise or remove. No limit is the safety mechanism.

- Minimise VictoriaLogs calls per client request: reuse cached answers,
  extents and settled steps, coalesce identical in-flight work across clients
  and replicas, push work down so VictoriaLogs returns aggregates.
- The proxy shields VictoriaLogs: bounded fan-out per request and replica,
  bounded heavy-call concurrency, Loki's back-pressure statuses, a separate
  lane for label and label-value calls.
- Parallel VictoriaLogs calls are sized by the request and bounded; memory is
  bounded by construction (chunking, streaming, aggregated input), not by a
  limit that rejects.
- Shareable state lives in the fleet cache so replicas reuse each other's work.
  Data is not routed to a key's owner, with one exception (owner decision,
  2026-12-05): the fleet single flight for cold query and query_range keys
  (`internal/proxy/fleet_flight.go`, registry `peer-cache-fleet-single-flight`).
  A replica that misses a key in every tier asks the key's ring owner to run
  or join the VictoriaLogs call and makes its own call when the owner cannot
  answer within a short timeout; same key, same answer only. The owner relays
  the value its response cache keeps, or a failure its error layer recorded in
  a class a local follower is handed; never its own cancellation, timeout or
  queue.
- Pull requests that change VictoriaLogs calls state the calls per request
  (first, repeat, refresh), their growth with replicas and clients, and the
  memory and concurrency bounds. See CONTRIBUTING.md, Performance Rules.

## Security review in every change

Every feature, fix or refactor gets a small security review of what it adds or
modifies, and every pull request records the result in its **Security review**
section (see `.github/pull_request_template.md`). The proxy parses untrusted
query text and headers for many tenants in front of a shared VictoriaLogs
cluster, so check at least:

- Untrusted input: which query text, parameters and headers reach the change,
  and what a crafted value can make it do.
- Resource bounds on crafted input: memory, CPU, regexp compilation, nesting
  and recursion depth, fan-out, cache growth. Fuzz new parsers and decoders.
- Tenant isolation: cache and plan keys carry the tenant scope; no answer is
  reused across tenants or served to a peer for another tenant. State learned
  from a tenant's data is kept per VictoriaLogs tenant scope: a request reads the
  learned field aliases only through `p.labelsFor(ctx)`, the view of its scope
  (`internal/proxy/label_alias_scopes.go`; `TestNoRequestPathReadsAliasesUnscoped`
  fails on an unscoped read), and an in-memory memo of text computed through
  them keys in `aliasMemoKey()`.
- Credentials in keys: a credential (forwarded header or cookie, backend
  basic auth) reaches a cache key, snapshot or log line only through the keyed
  digest in `internal/proxy/credential_digest.go`, never as a plain hash. A
  key that hashes the fingerprint appends `credentialScopeMark`, so the peer
  cache keeps the entry on its replica (`peerPushAllowed`).
- Query injection: LogsQL is built from typed nodes or properly quoted values,
  never by splicing client text; client text never becomes proxy-internal
  syntax.
- Error bodies: clients see only the Loki error layer, never VictoriaLogs
  messages, URLs or internal details.
- Logs and telemetry: no credentials or tokens, bounded label cardinality.
- Admin and peer routes keep their authentication.
- Caller authentication (`-server.auth-users-file`) covers every route by
  default: a new route is protected unless it is added to
  `clientAuthExemptPatterns` (internal/proxy/client_auth.go), which holds only
  probes, `/metrics` and routes with their own credential. A new listener puts
  `WithClientAuth` in front of its mux. Never read `Authorization` for another
  token while caller authentication is on (it is the caller's);
  `TestClientAuth_EveryRegisteredRouteIsProtectedOrExempt` checks every
  registered pattern.
- Concurrency: no data races or goroutine leaks; work stops when its last
  waiter cancels.
- Dependencies: no new module without review; versions and checksums pinned.

Write "no security-relevant surface" with the reason when nothing applies.
Report a vulnerability privately as described in `SECURITY.md`, never in a
public pull request or issue.

## Performance stats in every PR

Every pull request records what it costs in its **Performance** section (see
`.github/pull_request_template.md`): a base-vs-PR table for the code it
touches, measured on the same machine with `benchstat` (at least 6 runs; name
the machine and `GOMAXPROCS`):

- CPU: `ns/op`, or the CPU time of a request path;
- memory: `B/op` and `allocs/op`, and peak RSS when the change can grow it;
- latency: the per-request time, or p50/p95 when a request path changes;
- the change against base, faster or slower, and why.

A refactor, or code no handler calls yet, still measures its own new code and
says why the request path does not change. A change to answers or routes keeps
its timing tables against Loki and its load test on top of this. Commit the
benchmark rather than a throwaway one, and name it in the registry decision.


## Local proof in the pull request before CI

Every pull request carries its own evidence, from a build and test of the branch on an isolated stack, in its
description before it relies on CI. CI confirms the evidence; it is not the first or only proof.

- Scope it to the change. Show the data the change moves, as tables: new or changed metrics scraped together with the
  actions that produced them, or API answers of main, the branch and Loki, VictoriaLogs calls and bytes, timings,
  benchmarks, load, restart or peer behaviour.
- Show screenshots of the dashboard panels or Grafana Explore and Logs Drilldown scenes that show the change itself,
  with main, the branch and Loki side by side where it applies, and the control scenes.
- State the date, the head SHA, the versions, the data set, what was not verified, and any later commit the run does
  not cover. Keep CI results in a separate section.
- Host local images on the `pr-visuals` branch under `pr-<number>-local/`. CI replaces the whole `pr-<number>/`
  folder; remove the `-local` folder after the merge, as pruning does not match it.
- The `PR Local Proof` workflow (`scripts/ci/check_local_proof_pr.py`) fails a ready pull request whose section is
  missing or holds only the template text. Drafts and automation pull requests pass; the reviewer judges the evidence.
- Release, documentation, CI and test-only pull requests keep their exemption from product visuals and show their own
  local check results.

## Short development loop: local checks that touch the change, CI for the rest (hard rule)

A change is pushed as soon as its own checks pass. The repeat of what CI runs anyway is not done locally, and a
change never waits in a shared queue for it.

- Before the push, run locally only what proves this change: the build, `go vet`, lint on the touched packages, the
  tests of the touched packages (`-run` for the touched tests), the conformance and changelog gates, a check that no
  conflict marker is left, and a read of the diff.
- Run locally the proofs CI cannot give, and put them in the pull request body: the stack A/B of main, the branch and
  Loki, the Grafana scenes, the timings and calls the change claims, and the fleet proof when a cache key or its bytes
  change. These are the only long local runs.
- Do not run locally what CI runs: the whole `internal/proxy` package, the whole query corpus and plan suites, the
  whole `-race` run, the shard suites and the full lint matrix. Do not wait in the shared heavy queue for them. Run one
  locally only to reproduce a failure CI reported, or for a class of change CI does not run.
- Push early. CI is the gate for the rest; read its failures and fix only those.
- A merge of main into a green pull request is pushed without local gates (conflict-marker check and diff read only).
- After every push, update the pull request body: head SHA, what was proved locally, what CI confirms, and the
  "Not ready to merge" list.

## Every answer equals Loki: data, status, error, visuals (hard rule)

A pull request is ready only when everything a client sees equals Loki's answer, at full quality, always. This holds
for rows the base branch already gets wrong; "main differs too" is not a reason to leave a difference.

- Data: the same series, labels, timestamps and values to the last digit, the same ordering and the same line text.
- Status and errors: the same HTTP status, `errorType` and message text, on every path, including limits and runtime
  errors. No 500 where Loki answers 200 or 400, and no 400 where Loki answers 200.
- Visuals: Explore and Logs Drilldown show the same panels, counts and states as Loki.
- Every error status, `errorType` and message text, and every limit answer, comes from the unified resolver: the
  limit resolver (`internal/proxy/limit_resolver.go`) for bounds, and the one typed-error layer for the rest. No
  hand-written status, `fmt.Errorf` text or local fallback branch outside it; a new error class is a resolver and
  registry entry first.
- Prove it per row in the pull request body: a table of the base branch, the branch and Loki with a "PR = Loki" column
  that is honest. Any "no" row keeps the pull request under "Not ready to merge" until it is fixed, or the owner has
  decided in writing that it stays.
- A difference found on the way is fixed in the same pull request when its cause is in the touched route. Otherwise it
  is listed in the body with its exact query and the Loki, base and branch answers, and reported to the owner.

## No draft pull requests (hard rule)

Open every pull request as a normal pull request, never as a draft.

- While anything is open (a row that differs from Loki, a missing proof, a slow row, a failing check the change causes,
  a pending owner decision), the description starts with **Not ready to merge** and a short list of those items.
- Update the list as the work lands. When nothing is open, remove it and say that the pull request is ready.
- The other rules do not change: a pull request that lists open items is not merged.

## Compare with the right baselines in every PR (hard rule)

Every pull request names which baselines it compares with, and shows the comparison as tables with versions and the
base SHA. The baselines depend on what the change touches.

- **The change touches a Loki component:** compare with real Loki, next to the base and the PR. A Loki component is
  anything a client sees as Loki: LogQL parsing, validation and planning, the `query` and `query_range` routes and
  every other Loki route, response shapes, error answers, labels, series, patterns, volume, detected fields and
  levels, tail, Explore, Logs Drilldown and the Grafana Loki data source. Show Loki, base and PR for the answers
  (data and errors) and for the timing (cold, repeat and refresh), with the VictoriaLogs calls of each. Use recorded
  Loki answers or a live Loki of the pinned version.
- **The change touches only the proxy-to-VictoriaLogs side:** compare with VictoriaLogs and the base. This covers the
  VictoriaLogs read path, the LogsQL text the proxy sends, VictoriaLogs caching and coalescing, connections, and
  limits on that side. Show the direct VictoriaLogs answer and timing, the base and the PR. Prove that no
  client-visible answer changes: a differential of the client answers of the PR against the base, and against
  recorded Loki where the shape has a Loki answer.
- **Codes are verified like answers (hard rule).** Every status code, errorType, error text and header that Loki
  sets, for every shape the change touches, is verified against Loki exactly like query correctness, data answers and
  performance. The Error answers section shows Loki, base and PR rows (recorded Loki answers or a live Loki of the
  pinned version). Where the base differs from Loki, the PR answers Loki's. Limits and refusals are decided in one
  place, the limit resolver (`internal/proxy/limit_resolver.go`, the limits registry and `TestLimitSites`), so similar
  queries get the same code. A query Loki rejects fast is rejected at the first step, with Loki's text and as fast as
  the base. No inline bound, no free-text limit error, and no VictoriaLogs status or text reaches a client.
- **No row may differ from Loki (hard rule).** Full Loki compatibility is the goal on every level: status codes,
  errorTypes, error texts, content types, data and performance. A PR body does not keep a row where Loki answers and
  the proxy answers differently, for example `500 ResourceExhausted` where Loki answers 200. "The same as the base",
  "main's route" and "a follow-up slice" are not reasons to keep it. Fix the row in the PR. If the owner decides to
  leave it, name the row and the decision under "Not covered here" and under "Not ready to merge". Check every route a
  query can take, not only the optimised one: the regexp twin of an exact filter, the raw-row evaluator, the small
  limit e2e variants, adversarial data where the sources disagree, and the production default limit with more data
  than the limit. A buffering cap is never an answer. Memory stays bounded by chunking and streaming, and the answer
  is Loki's.
- **Reuse and centralise (hard rule).** Look for the existing mechanism and extend it before you write a new one:
  the limit resolver for every limit, refusal and code, the one error layer, one shared time-chunked bounded reader,
  answer streaming, the backend call budget and the registry. A second copy of a mechanism in another PR is a review
  finding. Extract the shared helper and let both PRs use it.
- When it is unclear which class the change is in, it touches a Loki component: compare with Loki.
- State the class and the reason in the body, in the Local proof section. Name the baselines in the table headings:
  Loki version, VictoriaLogs version and the base SHA. A comparison with a baseline that does not apply is not
  evidence. A missing baseline that applies is a blocker, like a missing visual.

## AST/planner changes require runtime API and Grafana proof

A microbenchmark alone does not prove an AST/planner optimization. Every
product PR changing the parser, query plan or lowering includes current-head
evidence from the existing registry-selected API A/B and native Grafana
Explore/Logs Drilldown harnesses, against main and Loki. Keep the general
regression controls and the PR-specific query/scene; controls alone cannot
stand in for an affected construct. Release, documentation, CI, chart and
test-only PRs keep their existing exemption from heavy product checks.

- Cover the relevant ranges and steps, including large 12h/18h/24h/48h
  windows when the change affects them. Preserve the function's lookback,
  evaluation phase, inclusive end, empty results, labels and error answers.
- When Loki cannot serve a large request, compare every evaluation point
  with smaller Loki/oracle requests on the identical input and grid. Save
  the answers in the A/B run's saved results (its raw artifact; the A/B
  harness stitches them, bench/ab/README.md), check that partitions
  have no holes/overlap, and retain a whole-request check at smaller ranges.
- Report real API latency, response bytes, CPU and observed resident memory,
  scoped VL calls/bytes and cache reuse where available. Report Grafana
  settlement time, browser thread work, sampled JS heap and network bytes;
  distinguish the first useful data from a finished complete view.
- State the SHAs, versions, fixture/time coverage, steps, cold/repeat/refresh
  state, sample counts and measurement limits. A failure, a truncated
  response, a missing capture or an unavailable Loki reference is not a
  speedup or a successful parity comparison. A sampled memory value is not
  an exact allocation count or an unsampled peak.
- CI must retain these measurements in the existing A/B/visual artifacts
  and fail a required proof when its measurements or targeted coverage are
  missing. Use the existing selectors, registry, capture/comparison code and
  PR evidence pipeline; do not create another performance or quality catalog.

An optimization is accepted for its demonstrated user-facing speed and
resource cost as well as correctness. The existing no-regression and
Loki-performance rules still apply; a local helper improvement cannot close
a real Grafana performance gap without its runtime proof.

## Test coverage of at least 90% (hard rule)

Total Go test coverage (the `coverage_pct` of the PR quality report, the README badge) is always at or above 90%.
Every pull request that adds code adds the tests that cover it, and checks the head coverage in its quality report
before it asks for a merge. While coverage is under 90%, a pull request may not lower it at all, and raising it comes
before other test work. `scripts/ci/check_quality_gate.py` holds this: `check_coverage` fails a head under the floor
that is lower than its base, and a head that drops below the floor; above the floor a drop within the run-to-run
tolerance passes. Never lower the floor or add tolerance to get a green check. Coverage tests assert behaviour (Loki's
answers, edge cases, errors and limits), not lines touched to move the number; extend the existing tables, oracles
and fuzz targets.


## Docs, rules and skill in the same pull request

A pull request updates every README and `docs/` page its change affects, in the same pull request: compatibility
coverage (Loki differences fixed or newly known), performance (what got faster and where it is measured), the query
plan's progress, and configuration and observability for new flags and metrics. Generated pages are regenerated
(except the files the regenerate bot owns, below); hand-written pages are edited; public pages state the current behaviour only. A pull request that sets or changes a
working convention adds it here (and to the pull request template when it is a checklist item). List the docs a pull
request touches in its description.

A real-life scenario (what a user does, before, after, Loki, VictoriaLogs cost, method and differences) lives in
`docs/real-life-scenarios.md`, and its figures are never typed by hand. To add or refresh one, commit the measurement
record under `bench/scenarios/results/` with only the fields the tables read (no local paths, user names or tokens),
add it to `recordNames` in `test/scenarios`, give it a renderer and a `[//]: # (scenario:NAME:start)` / `:end` block, and run
`go run ./test/scenarios`. CI lint runs it with `-check`. A figure without a record is not published; name it on the
page.

## No performance regression; bring touched components to Loki's speed

A pull request never makes anything slower than its base: proxy CPU, memory,
allocations and latency, and the work it asks of VictoriaLogs (more requests,
or a heavier filter such as a regexp in place of an indexed one). Fixing an
answer is no exception: find the exact form that is also fast.

When a pull request touches a component that is already as slow as Loki or
slower, or its change makes something slower, bringing that component to
Loki's speed or better is part of the same work, not a follow-up. Measure it
(`benchstat`, the cost on VictoriaLogs, timings against Loki for the affected
query shapes) and keep improving it. Only when that is not possible within
the change, show why with numbers and ask the maintainers before it ships.

A cold run that is a first request for a selector whose state the proxy has not built, where Loki answers from a
structure it built at ingest (the Drilldown patterns of a selector, from Loki's pattern ingester), is a "first ask":
its shape carries `first_ask_max_s` in `bench/ab/shapes.json` and is held to that absolute bound instead of Loki's
time; its repeats keep the 2× bound (`bench/ab/README.md`, "First ask, state not built"). The bound comes from
measured stack runs, and only such a request gets one.

Every Logs Drilldown page request has a budget of VictoriaLogs calls, serial
rounds, answer time and failed answers, and every page one of calls, first
and last answer, in `conformance/registry/drilldown-request-budgets.json`
(registry `drilldown/page-request-budgets`). `TestDrilldownRequestBudgets`
measures them with the shipped flag defaults behind a VictoriaLogs that
answers every select in 4 s of virtual time (testing/synctest), so they are
counts, not timings. They are recorded and checked with `-race` and four
scheduler threads, as CI runs the package (without `-race` the test skips).
The proxy runs inside a synctest bubble there: a `sync.Mutex` or `sync.Once`
held across a VictoriaLogs call, or a lazily built package-level value first
used inside the bubble (the shared zstd encoder), stalls or breaks it. Wait on
a channel or a `sync.WaitGroup` across calls, and warm such globals in
`ddWarmGlobals`. A change that makes a request cost more fails; one that
makes it cheaper fails until it lowers the budget with
`LVP_DRILLDOWN_BUDGETS_UPDATE=1`, which never raises one. Raising a budget is
the maintainers' decision. A changed flag default fails
`TestDrilldownGateDefaultsMatchFlags` (cmd/proxy) until
`internal/proxy/testdata/drilldown_gate_defaults.json` is rewritten with
`LVP_DRILLDOWN_GATE_DEFAULTS_UPDATE=1` and the budgets are run again.

Regexps sent to VictoriaLogs avoid character classes that are wide, hold the
ASCII letters and are closed under case folding (`[^"]`, `[^"\\]`,
`[^0-9.:]`). Go's regexp/syntax prints such a class in about a millisecond,
and VictoriaLogs prints each regexp several times while it simplifies it on
every query parse: 4-10 ms per class per query on v1.49.0 and v1.53.0. Write
a run `[^set]*` as `vlNotInRun(set)` (`(?:[^setA-Za-z]*[A-Za-z]*)*`, for a set
without letters). Splitting the letters out as an alternation does not help:
the parser merges `(?:[^setA-Za-z]|[A-Za-z])` back into `[^set]`. A `^`
between the two alternatives keeps them apart only where the class can
never stand at the start of the text. Time a new regexp with VictoriaLogs'
own parser (`logstorage.ParseQuery` from the `test/oracle/vl` module) on both
versions, and its per-line match cost with a Go benchmark.
## AST/planner changes leave no Loki difference (hard rule)

Every change that routes or plans queries through the AST flow gives those queries full Loki compatibility.

- Eliminate every difference from Loki on the query classes the change touches: differences already on `main`,
  differences of the string translator and differences found while working. A class left delegated, or a registry case
  left open, does not finish the change.
- VictoriaLogs does the work where its answer is exact; otherwise the proxy evaluates it with bounded memory and a
  documented limit. Never approximate. The proof is real Loki.
- Where the exact answer costs more than the performance bounds allow, or conflicts with another rule in this file, the
  pull request states the measured options and waits for a decision.
- The pull request body lists every remaining difference on the touched classes; the target is none.

## Planner first: every case goes through the plan until the switch (hard rule)

Until the whole proxy serves from the plan, every fix and every optimisation is made in the plan/AST flow, and every
case a pull request touches is checked through it.

- A fix is a plan, lowering or route change (`internal/queryplan`), never a new branch in a handler or in the string
  translator. If a part cannot be done in the plan (for example the cost of decoding rows in the evaluator), the body
  names that part and why; it does not become a one-off elsewhere.
- Every query shape a pull request touches or fixes is a corpus or registry case, and its route is checked by the plan
  tests (`TestPlanShadow`, route and predicate parity, the generated grids). The body states for each case whether the
  plan serves it (native), the plan reads it as a held divergence, or it is still delegated; a delegated case is an open
  item under "Not ready to merge" with the step that moves it, not a finished change.
- A newly found difference is moved to the plan route in the same pull request when the plan can serve the class;
  otherwise it is listed with the exact query, the three answers and the plan step that removes it.
- Planner changes carry per-stage latency, cost and cache metrics, and the planner's choice (route, parts, guards) is
  visible in the request's debug fields so a reviewer can see which route answered.
- A part the proxy evaluates itself is a typed plan decision, not a handler's own choice: the template stages of a query
  (`lower.DeclareTemplateStages`, the split and the stages the evaluator runs) are answered by the lowering's entry
  points as `lower.TemplateStagesError` when the answer reads what they write (`lower.TemplateStagesReach`), and the
  handlers read the split from it. The error unwraps to `NotLoweredError{"proxy-evaluated template stages"}` for code
  that only asks whether the plan writes the query; the metric differential counts such rows in `plan_proxy_evaluated`,
  apart from `plan_delegated` (per request kind `proxy_evaluated_runs`, apart from `not_plan`), `plan_routed` plus
  `plan_proxy_evaluated` and `plan_runs` plus `proxy_evaluated_runs` may only rise, and route parity keys the rows'
  digests and VictoriaLogs calls under the construct "proxy-evaluated template stages". The declaration is held to
  the handlers by `TestTemplateStagesDecisionMatchesTheHandlers` (no request declared that the handlers do not
  evaluate, none evaluated whose lowering delegates it undeclared).

## Serving a construct from the query plan

A construct moves from the string translator to the typed plan (`internal/queryplan/lower`, written by
`physical.Encode`) by being added to `proxy.QueryPlanFlippedConstructs`, behind `-query-plan-lowering`.

- The plan must write the translator's text byte for byte, not an equal parsed query: the text is the cache key and the
  request VictoriaLogs sees. `TestPlanShadow` and the generated grids assert it for every native row under the 12
  profiles; fix a difference of spelling in the AST builders, never in `internal/translator`. Where the translator is
  wrong against Loki, the plan writes Loki's reading as a recorded known divergence; once the proxy serves such a row
  (`proxy.PlanServedText` answers it), the shadow holds it to that text and counts it `native_loki_held`, which needs
  the case's Loki differential in `servedDivergences`. Corpus queries the request validation rejects are `rejected`,
  never rows.
- The lowering decides from the parsed tree, never from a copy of the translator's reading of the text: no text screen
  turns a spelling away because the translator misreads it. A spelling the translator reads otherwise than the tree is
  named in test code (`internal/testutil/translatorspelling`, one registry case per spelling class), counted by the
  shadows as that case's known divergence, and held to Loki by a differential (`TestPlanSpellingsMatchLoki`); a new
  class adds its recogniser there, its rows to the differential, and a response key fence where an answer cached for
  the spelling changes. Shadows and grids hold the lowering to the translator's text of what the handlers read
  (`proxy.RequestQueryText` and the quantile clamp, `handlerText` in their tests).
- Decide eligibility before planning (`logql.MayHaveNonFilterStage` and a first-byte test for log queries): a query the
  plan does not cover pays no plan. `TestFlipScreenAdmitsEveryNativeRow` holds the screen to the native rows. A log
  query with more than line and label filters moves by stage family (`proxy.QueryPlanFlippedLogStages`): it goes
  through `lower.ScreenLogStages` (the metric screen's pass in log mode, no allocation) and the typed gate
  `servesLogStages`; a new family adds its class to the screen, its shapes to the benchmark, and
  `TestQueryPlanLowering_LogScreenCorpus` and `TestQueryPlanLowering_LogCorpusTextParity` hold it on the corpus. A
  family flips only once its plan path costs no more than the translator in allocs/op and B/op on
  `BenchmarkTranslateQueryMissShapes` (a template, regexp or pattern that changes on every request included) and on
  `BenchmarkTranslateQueryMissShapesValidated`; the translation never adds a parse to a request: the validation keeps its
  parse in the plan memo for a query the plan serves (`lowersParse`), and a parse site goes through a counted helper of
  `internal/proxy/query_flow.go`. Metric
  queries go through `lower.ScreenMetricIn` (no allocation; it names the construct at the top and turns away what the
  typed gate or the lowering leaves to the translator): a new delegation in the metric lowering adds its class to the
  screen, and `TestQueryPlanLowering_MetricScreenCorpus` holds the screen to the gate on the corpus (no served row
  misnamed, under 0.5% of passed rows left to the translator, under 2% of served rows turned away).
- No shape may allocate more than its base (benchstat of `BenchmarkTranslateQueryMissShapes`, base against branch); add
  the new construct's shapes to it. Add the construct to the route-parity test
  (`TestQueryPlanLowering_RouteParity`), which runs the same queries with the flag on and off against a fake
  VictoriaLogs.

## Generated files the regenerate bot owns

The files of `scripts/ci/generated_files.py` `OWNED` hold counts over the whole registry: the census
(`conformance/registry/generated/census.json`, `conformance/reports/census.md`), `wiring.json`, the ranked parity gaps,
the coverage, translation and gap maps, the roadmap report, `docs/compatibility-coverage.md`,
`website/src/data/quality-vs-loki.json`, and the `quality-summary`, `translation-overhead`, `resource-comparison` and
`api-status` sections of README.md and the docs. A pull request does not commit them: two pull requests that both did
conflicted whenever either merged.

- Leave them as `main` has them. The lint job fails a pull request that edits them
  (`scripts/ci/check_generated_edits.py`, which prints the `git checkout origin/main -- <file>` that puts one back);
  the edits around the marked sections of README.md and the docs stay yours.
- The conformance gate runs `--generated pending` (the default): it regenerates them in its own checkout, so every
  check that reads them sees this change, lists the ones that differ, and puts the committed copies back when it ends.
  `--generated strict` fails on them like on any other stale file.
- After each push to `main`, `.github/workflows/regenerate-generated.yaml` regenerates them twice (the bytes must
  match), runs the strict gate and keeps one rolling bot pull request, `bot/regenerate-generated`, with auto-merge
  armed; it merges after the maintainer's approval like the release metadata pull request. Main's CI stays strict:
  on a push, stale owned files are "regeneration pending" while that pull request is open and younger than a day,
  and the conformance job fails when no bot pull request holds them or it is older (the regenerate workflow is red
  on the same age).
- The generated files a pull request's own tests read stay committed and strict (`generated_files.STRICT`: the
  proxy's error sites, the VictoriaLogs surface, the AST links), and so does
  every file a generator outside the gate writes (`error_registry.py`, the daily report's verified numbers).
  `conformance/registry/query-plan.json` is a golden, not a generated file.

## Published numbers

Every number the README, `docs/` and the website state is generated and kept current: a generator writes it, a
scheduled run (daily or weekly) re-measures it, and a gate fails when the committed copy is stale. The comparison
with Loki is the model: `conformance/scripts/perf_evidence.py --quality-summary` and `--site-data`, run by
`bench/ab/daily.py`, checked by `scripts/ci/check_conformance.py`.

- A figure that is not generated yet is labelled with its date, commit and method, and never presented as current.
- The daily report (`.github/workflows/daily-report.yaml`) re-verifies the registry, error, grammar-sweep and
  performance numbers live and writes `conformance/registry/generated/verification/summary.json`; the block between
  the `verified-numbers` markers (README, `docs/KNOWN_ISSUES.md`, `docs/real-window-compatibility-gaps.md`),
  `conformance/reports/verification.md` and `website/src/data/verification.json` state them with the date, commit and
  versions they were verified on (`go run ./test/dailyreport -docs`). The conformance gate fails a stale page; the daily
  report, on `main`'s schedule, fails when the committed daily numbers are older than 48 hours or a weekly one older
  than 8 days (a report pull request left unmerged). Elsewhere, pull requests included, old numbers only warn.
  A page that states one of these numbers carries the markers.
- Show the whole distribution, not only medians: the p90 and the slowest queries, by time range, and the heaviest
  queries users wait for, next to Loki's.
- State the current measured position only. README, docs and marketing pages do not compare with earlier
  versions of the proxy ("regression", "no longer", "improved from") or explain why a past build was slower; that
  history belongs to pull requests and the changelog.

## Workflow steps fail when their commands fail

A workflow step that pipes a command into `tee` or `tail` runs with `shell: bash`, which GitHub starts with
`-eo pipefail`. A step with no shell gets `bash -e`, and its pipeline exits with the status of `tee` or `tail`, so
the step passes when the tests behind it fail. Leave pipelines into early-exit consumers (`head`, `grep -q`) under
the default shell, because pipefail turns their writer's SIGPIPE into a failure.
`TestWorkflowStepsDoNotMaskPipeFailures` (`test/ciworkflows`) holds the rule. Its allowlist names the steps that
still hide failures on main. Each entry is removed in the same pull request that fixes that step's failures.

## CHANGELOG entries stay under [Unreleased] in the merge

A release cut while a pull request is open moves the branch's `[Unreleased]` entries into the new version section
as soon as the branch meets main again (squash merge, "Update branch" merge, rebase), without a conflict. Judge the
merge, not the head: `check_changelog_pr.py` reads the `git merge-tree` result with the base, and the
`changelog-merge` status (`changelog-merge.yaml`, `scripts/ci/check_changelog_merge.py`), re-evaluated on every push
to main, is red while a pull request that changes `CHANGELOG.md` is stale across a release or its merge files an
entry under a version whose tag lacks it. Do not merge a pull request whose `changelog-merge` status is pending or
red: update the branch and check the entries are still under `[Unreleased]`.

## Logging rules

The proxy's logs have consumers the repository does not see: dashboards, alert rules, log queries and people who
search them. [docs/logging.md](docs/logging.md) is the one page for every line, key, limit and flag.
Rules 1, 3, 4 and 5 name a check. Rules 2, 6 and 7 are review rules: the reviewer reads the diff against them.

1. **Evolution, not revolution.** The default output of a line stays compatible. A default change never renames or
   removes a line body or a key, and never changes the meaning, unit or type of a key or the severity of a line.
   Additive changes are always allowed (a new key, a new line, new documentation). A change that removes, merges,
   limits or re-levels a line is opt-in through a flag (an existing flag if one fits). It may become a default only
   when the pull request proves that no consumer depends on the old output. It keeps a way to restore the old output.
   Check: the existing log tests stay unchanged, and a test pins the default output of the changed line.
2. **Standard names and types.** Keys follow the OpenTelemetry semantic conventions (`http.*`, `url.*`, `server.*`,
   `client.*`, `error.type`, `exception.*`, `event.name`) and the logs data model (severity, body, `trace_id`,
   `span_id`).
3. **Plain shape where no standard exists.** One JSON object per line. Flat keys. Scalar values only for a new key (no array, no
   map, no nested object; the existing `proxy.steps`, `upstream.calls_by_type` and `severity` stay as they are). Stable snake_case names, or dotted names that follow the existing group. A key with no
   convention starts with `loki_vl_proxy.`. One unit for each kind of value, in the key name (`_ms`, `_bytes`,
   `_seconds`); a new duration is a float in milliseconds. A short human message as the body. Bounded values.
   A request id is for the logs only: it is not sent to a backend, not part of a cache key and not a metric label.
   Check: `TestLogSitesKeysAreInTheDocsAndFlat` rejects a key that is not a lower-case dotted or snake_case name.
4. **No query text, client address or credential by default.** A line carries the hash and the length of a query
   (`redactQuery`), not its text. `-debug-log-raw-queries` and `-slow-query-log-raw-queries` keep their behaviour.
   The lines that carry query text today are listed in `rawQueryLogSites` in `internal/proxy/log_sites_test.go`.
   Check: `TestLogSitesWriteNoRawQuery` fails for a new site that logs a query without a redaction helper.
5. **Every line and key is in the docs table.** Each line body is a row of the table of log lines in
   `docs/logging.md`: body, level, when, whether it is sampled and by which flag, main keys and the OpenTelemetry
   convention status. Each key is a row of its key index. Check: `TestLogSitesLineBodiesAreInTheDocs` and
   `TestLogSitesKeysAreInTheDocsAndFlat`.
6. **A new limit or error class has a log key and a metric.** Add it to the table in `internal/config/limits.go`
   (the flag, the error, the metric) and name its key in `docs/logging.md`.
7. **A pull request that changes logs carries four things:** the update of the docs table, a test, a CHANGELOG
   entry, and in its description a table of every log change with the columns: change, default changes (yes or no),
   proof, and the flag that restores the old output.

## Public repository hygiene

This repository is public. Code, tests, docs, `AGENTS.md`, the CHANGELOG, commit messages and pull request text
carry no deployment-specific name, address, identifier or internal tool name: no company or team name, no cluster,
pod, tenant, host, datasource or dashboard name, no IP address and no name of an internal pipeline or tool.
Production evidence appears only in neutral words and numbers (for example "one request made N calls").
Check: grep the diff and the pull request text for such names before the review.

## Production investigations

Cache investigations and operational checks must be reproducible in a deployed
proxy. Reuse existing runtime metrics first; when a required signal is missing,
add bounded metrics or structured diagnostics and document the production check.
Laboratory-only instrumentation must not be presented as production visibility.

- Keep Prometheus and OTLP definitions consistent. Use fixed labels; never put
  queries, selectors, keys, tenants or credentials into metric labels or logs.
- Distinguish client requests, internal tier lookups, exclusions, background
  admission, backend requests and body completion. Separate decoded consumed
  bytes from encoded network traffic and requested spans from scanned rows.
- Explain counter resets, process churn, measurement boundaries and partial
  observations. Pair resource deltas with successful answers and errors; reduced
  transfer due to failures is not an optimization.
- Normal hits/misses and exclusions belong in metrics or debug diagnostics.
  Keep actionable error/timeout events bounded and free of raw sensitive text.
  Test exporter consistency, outcomes, error propagation and cancellation.
- Put concrete metric queries, log fields and interpretation limits in a runbook
  alongside the delivered behavior, including what still cannot be measured.

## Reuse the existing local test stack

Use the operational checklist below for local browser and end-to-end checks.

- Before running browser or end-to-end checks, inspect the already-running
  Grafana, Loki, proxy and VictoriaLogs containers, ports, Compose project
  labels, health and service URLs. Reuse that stack and its existing datasets
  whenever the test contract allows it.
- Never start a second Compose project or duplicate Grafana/backend/proxy
  containers to make a test convenient. Run test groups sequentially against
  the one existing stack.
- Prefer existing tests, fixtures, helpers and CI evidence. Extend them only
  when a required behavior or edge case is not covered; do not create parallel
  test setups or duplicate coverage.
- Check whether a test mutates state or re-ingests data before reusing the
  stack. If it requires a clean state, reset/recreate only the existing stack
  in place when that is safe and preserves required data. Otherwise use a
  non-mutating test path or report the specific E2E limitation; do not silently
  launch another stack.
- Stop or remove only containers and resources created by the current task.
  Do not use broad Compose cleanup or `down -v` against a stack whose ownership
  or data-retention requirements are uncertain.
- If no compatible stack is already available, finish the local checks that do
  not need it and state what must be run in the existing environment. Ask
  before creating a new stack.
- Report which services and tests were reused, what was executed, and any
  state or compatibility limits. Unit tests alone are not end-to-end proof.

## CI tooling is Go, not Python (hard rule)

New CI, conformance and harness code is Go, and an existing Python tool moves to Go one at a time, ordered by the CI
time it saves. A tool moves only with an equivalence proof: the Go form and the script give the same bytes or verdicts
on the repository tree, on recorded inputs and on hostile edge inputs (recorded answers of the script are committed
as test data, so the proof stays after the script's scan is removed). A Python entry point may stay as a thin wrapper
that starts the Go command. The first move is the surface inventory scan (`test/registry/vlsurface`, started by
`conformance/scripts/sync_vl_surface.py --offline`): about 18 s in Python, about 0.2 s in Go, three runs per pull request. The matrix report (`test/registry/matrixlink`)
and the error registry (`test/registry/errorregistry`, with its 12.8 s of unit tests) followed; the Python-layout JSON writer they share
is `test/registry/pyjson`. The census (`test/registry/census`) and the error call-site scan
(`test/registry/syncerrors`) came next; the helpers they share are `test/registry/pyre` (patterns that read text the way Python does)
and `test/registry/replay` (the harness that replays a script's recorded answers). The A/B harness's pattern-history wait
(`bench/ab/perf_matrix.py` `settle_pattern_history`) is the Go command `test/registry/cmd/settlepatterns` behind a thin
Python adapter: the wait's own work is 0.9 ms against the script's 11.8 ms per poll of two 3000-line bodies (the call
through `go run` costs about 115 ms, a built binary about 26 ms, twice per patterns shape); the answers equal the
script's on 334 recorded cases, and the history wait is skipped for a proxy run with `-patterns-full-range=false`.
The harness's reference validity decision (`perf_matrix.py` `mark_incomplete_reference`) is the Go command
`test/registry/cmd/refvalid` behind a thin adapter, asked only for a Loki 200 of at least the query timeout (`go run`
about 55 ms): a `query_range` read answered after Loki's query timeout holds holes, so it is an unavailable reference
and is stitched like a timed-out read; 437 recorded rows equal the old function's, but the 36 slow reads named as the
intended difference.
The perf gate's decision (`bench/ab/over2x.py` `gate`, with its base-elsewhere and kind rules) is the Go package
`bench/ab/gate` behind a thin adapter (`bench/cmd/gate2x`, built once per source state and kept open as one `-serve` process per run: a gate call 0.53 ms A gate-only pull request needs the `ci-full` label to select perf-smoke (owner 2026-12-24); without it the classifier selects nothing to measure. A cold finding of a shape with `end_offset` cannot be re-sampled (no spare window), so the over-base rule does not judge its cold mode (`no_resample` in the gate input); every other cold finding is re-sampled by `cold.recold` before the closing judgement.
through the pipe on the 1711 replay inputs (p50 of 7; 7.9 ms when a process started per call), against 0.10 ms for the
Python function in process, because the summaries and the listed baseline are serialised; the Go function itself is
about 5x faster than Python over the replay; `merge_failing` and `cold_vs_base` are Go too, 0.095 ms per call through
the pipe against 0.019 ms in Python, and equal on 10266 recorded and forced inputs). With
the over-base rule off it equals the Python function byte for byte on 1711 recorded and hostile inputs
(`bench/ab/gate/testdata/gate-replay.json.gz`, 1711 inputs); the rule (owner 2026-12-24, variant B, constant `OverBaseVariant`)
fails a cold or warm row above 2x Loki with no 50 ms floor that is slower than the base beyond noise and by 10 ms,
after the shape's re-measure, and in the closing judgement (`final`) a finding no re-measure repeated fails as
unconfirmed instead of passing silently.
