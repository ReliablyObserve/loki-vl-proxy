<!-- pr-quality-report -->
## PR Quality Report

Compared with the PR base commit; measurements below are scoped to their linked run.

Base 7aa6eb3e398c2a052d0b69d11fac469d4a378150 → PR 06fd1279ca65e6f3615d38835d450c5cd905ccd0; tested merge 2fe828e0f28871ec6e0a638153fd3c6eccb3a593.

Focus signals:

- Exact case comparison: 4 newly skipped (3 top-level, 1 subtests); github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy TestDeleteTombstoneExtraFiltersOnVictoriaLogs, github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy TestErrorLayer\_NoVictoriaLogsLeakMixed/label\_values/mixed:query#5:empty:vl500, github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy TestOrderedMixedStatsActualRangeMatchesRecordedLoki.
- Exact case comparison: 31 removed (5 top-level, 26 subtests); github.com/ReliablyObserve/Loki-VL-proxy/cmd/proxy TestAnswerCacheTTLFlagsAndEnv, github.com/ReliablyObserve/Loki-VL-proxy/internal/cache TestPeerRestore\_ThroughputGate, github.com/ReliablyObserve/Loki-VL-proxy/internal/logql FuzzDottedNameError/seed#58.
- Exact case comparison: 26 new passing (2 top-level, 24 subtests); github.com/ReliablyObserve/Loki-VL-proxy/cmd/rules-migrate TestReadInputFromFile, github.com/ReliablyObserve/Loki-VL-proxy/internal/logql FuzzDottedNameError/seed#7, github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy FuzzDetectedLevelMatchesReference/seed#36.
- Declared API inventory: 25/27 read endpoints implemented, 19 linked to Loki comparison tests, 12 declared proven; 269 open compatibility gaps. These are registry counts, not a runtime pass percentage.
- Query semantics catalog: 301 cases, 13 parser × depth paths, 192 exact metric-point contracts, 2 ranked-step contracts, 62 exact log-entry contracts, 0 performance-only scenarios; declared coverage, not a live pass count. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068604/attempts/1)
- Pinned Loki query matrix: 5 passed, 0 failed, 0 skipped cases observed in CI. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068604/attempts/1)
- Coverage increased 0.10 percentage points: 91.6% → 91.7%.
- Recorded conformance: 31 passed, 0 failed, 0 skipped, 0 incomplete parent tests; 26 passed, 0 failed, 0 skipped subtests. Linked execution only, not full Loki compatibility. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068599/attempts/1)
- Synthetic handlers: 4 paired cases; 0 regressed, 0 improved, 12 stable metric axes. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068601/attempts/1)
- 20 cases from the broader CI handler run (candidate only; no paired base or regression delta). See the synthetic microbenchmark details. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068599/attempts/1)
- A/B selected workload: 183 same; 0 new and 0 pre-existing Loki answer differences. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068664/attempts/1)
- Above 2× Loki: 0 new, 0 worsened, 1 known, 0 cleared, 0 locked, 0 lost below. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068664/attempts/1)

Additional affected checks are listed below.

Main-versus-PR whole-process CPU, peak RSS, physical SSD throughput/IOPS and per-layer evictions are not measured here. Synthetic allocations and fleet cache occupancy do not substitute for them.

<details><summary>Evidence sources and revision status</summary>

| Source | State | Result | Link | Notes |
|---|---|---|---|---|
| quality | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068601/attempts/1) |  |
| ci | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068599/attempts/1) |  |
| perf | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068664/attempts/1) |  |
| visual | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068609/attempts/1) |  |
| drilldown | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068622/attempts/1) |  |
| loki | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068604/attempts/1) |  |
| security | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068670/attempts/1) |  |
| vl | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068602/attempts/1) |  |

Pending, stale, unavailable and skipped sources contribute no measurements.

</details>

<details><summary>Coverage and tests</summary>

| Signal | Base | PR | Delta |
|---|---|---|---|
| Test count | 71439 | 71457 | 18 |
| Coverage | 91.6% | 91.7% | +0.1% (improved) |

Test count includes passing Go test/subtest events, not independent scenarios.

Current CI: 48 passed, 0 failed, 0 skipped, 6 top level passed, 42 subtests passed, 9 packages.
Result scope: internal packages \(existing CI artifact\).
Cache-package coverage: 92.3077% (candidate only).

</details>

<details><summary>Query semantics catalog: base versus PR</summary>

Declared query cases and parser paths in the base and PR source. These counts do not claim execution or parity; the Loki compatibility check supplies live proof.

| Signal | Base | PR | Delta |
|---|---|---|---|
| Registered cases | 301 | 301 | +0 |
| Tracked operations | 29 | 29 | +0 |
| Parser × depth paths | 13 | 13 | +0 |
| Exact metric-point contracts | 192 | 192 | +0 |
| Tie-tolerant ranked-step contracts | 2 | 2 | +0 |
| Exact log-entry contracts | 62 | 62 | +0 |
| Expected client errors | 31 | 31 | +0 |
| Expected server errors | 0 | 0 | +0 |
| Performance scenario definitions | 63 | 63 | +0 |
| Performance scenarios reusing quality cases | 63 | 63 | +0 |
| Performance-only scenarios | 0 | 0 | +0 |

The matrix is the query catalog for quality and later performance scenarios. Visual evidence remains separate.

| Live pinned Loki result | Passed | Failed | Skipped |
|---|---|---|---|
| Matrix cases | 5 | 0 | 0 |

Failing case IDs: none.

</details>

<details><summary>Query text handled as strings: base versus PR</summary>

Counted from the production source by `TestQueryTextSites` and held in `conformance/registry/query-text-sites.json`: a count may only fall, and the AST work takes each to 0.

| Site | Base | PR | Delta |
|---|---|---|---|
| LogQL/LogsQL parser calls outside the AST packages | 51 | 51 | +0 |
| Query text read with strings/regexp | 46 | 46 | +0 |
| Query text built from literals | 205 | 205 | +0 |
| Raw text in the LogsQL AST (DeferredExpr) | 9 | 9 | +0 |
| strings/regexp calls in the string translator | 690 | 690 | +0 |

</details>

<details><summary>Error compatibility: base versus PR</summary>

The answer of every Loki error message, route by route and error kind by error kind, against the recorded answers of a real Loki (`docs/error-compatibility-coverage.md`). A drop in either percentage fails the quality gate.

| Signal | Base | PR | Delta |
|---|---|---|---|
| Recorded Loki answers matched | 242 | 242 | +0 |
| Recorded Loki answers compared | 248 | 248 | +0 |
| Matrix cells covered | 73 | 73 | +0 |
| Matrix cells | 124 | 124 | +0 |
| Messages with a recorded answer | 36 | 36 | +0 |
| Loki error messages | 50 | 50 | +0 |
| Errors that match Loki | 97.6% | 97.6% | +0.0 pp |
| Error matrix coverage | 58.9% | 58.9% | +0.0 pp |

</details>

<details><summary>Query corpus: base versus PR</summary>

Every query the PR's tests send in, the LogsQL the proxy sends to VictoriaLogs, and the translator's LogsQL for each LogQL query on VictoriaLogs v1.56.0, v1.49.0 (the goldens). Targets are in `conformance/registry/query-corpus-targets.json`; counts grow with new tests, so they inform and do not gate. The gate is per query: a query on both sides that turned untyped, or whose golden our parser no longer reads, fails it.

| Count | Base | PR | Delta | Target |
|---|---|---|---|---|
| Client queries (tests and routes) | no base | 58622 | n/a | — |
| Client queries defined in more than one test | no base | 5959 | n/a | max 1240: worse |
| Internal parse call sites | no base | 26 | n/a | max 70: better |
| Valid LogQL client queries | no base | 34322 | n/a | — |
| LogQL queries with an untyped node | no base | 8265 | n/a | max 10887: better |
| Golden LogsQL translations | no base | 34322 | n/a | — |
| Goldens our LogsQL parser reads | no base | 29536 | n/a | min 905: better |
| Goldens that differ between VictoriaLogs versions | no base | 959 | n/a | — |
| LogsQL sent to VictoriaLogs | no base | 23574 | n/a | — |
| Sent LogsQL our LogsQL parser reads | no base | 23516 | n/a | — |

No base corpus: main's cached corpus for the base commit is missing or older than goldens, so nothing is compared or gated.

VictoriaLogs' own parser (`test/oracle/vl`, pinned per version) on the goldens, the LogsQL the tests sent and its own parser test cases:

VictoriaLogs v1.56.0:

| Count | Base | PR | Delta |
|---|---|---|---|
| Goldens | no base | 34322 | n/a |
| Goldens VictoriaLogs rejects | no base | 5586 | n/a |
| Goldens our parser reads | no base | 29536 | n/a |
| … with the same meaning to VictoriaLogs | no base | 28680 | n/a |
| Sent LogsQL (newest version only) | no base | 23574 | n/a |
| Sent LogsQL VictoriaLogs rejects | no base | 81 | n/a |
| VictoriaLogs test cases it accepts | no base | 899 | n/a |
| … our parser reads with the same meaning | no base | 483 | n/a |
| VictoriaLogs test cases it rejects | no base | 623 | n/a |
| … our parser accepts | no base | 14 | n/a |
| Stream selectors built as typed filters | no base | 41137 | n/a |
| … whose string-translator filter VictoriaLogs rejects | no base | 3 | n/a |
| … VictoriaLogs reads the same as the string translator's | no base | 41133 | n/a |

VictoriaLogs v1.49.0:

| Count | Base | PR | Delta |
|---|---|---|---|
| Goldens | no base | 34322 | n/a |
| Goldens VictoriaLogs rejects | no base | 5462 | n/a |
| Goldens our parser reads | no base | 29536 | n/a |
| … with the same meaning to VictoriaLogs | no base | 28680 | n/a |
| Sent LogsQL (newest version only) | no base | 0 | n/a |
| Sent LogsQL VictoriaLogs rejects | no base | 0 | n/a |
| VictoriaLogs test cases it accepts | no base | 733 | n/a |
| … our parser reads with the same meaning | no base | 465 | n/a |
| VictoriaLogs test cases it rejects | no base | 571 | n/a |
| … our parser accepts | no base | 14 | n/a |
| Stream selectors built as typed filters | no base | 41137 | n/a |
| … whose string-translator filter VictoriaLogs rejects | no base | 3 | n/a |
| … VictoriaLogs reads the same as the string translator's | no base | 41133 | n/a |

Constructs of VictoriaLogs v1.56.0 not covered by `internal/logsql`: none.
Constructs of VictoriaLogs v1.49.0 not covered by `internal/logsql`: none.
Regressions on VictoriaLogs v1.56.0: 0 goldens now rejected; 0 goldens whose meaning changed; 0 test cases no longer read the same; 0 typed selector filters that differ.
Regressions on VictoriaLogs v1.49.0: 0 goldens now rejected; 0 goldens whose meaning changed; 0 test cases no longer read the same; 0 typed selector filters that differ.

Loki 3.7.10's own parser (`test/oracle/loki`, test-only) against the proxy's query validation:

Client queries of the corpus:

| Count | Base | PR | Delta |
|---|---|---|---|
| Queries | no base | 35501 | n/a |
| Both accept | no base | 31313 | n/a |
| … with the same meaning to Loki | no base | 31312 | n/a |
| Both reject | no base | 3593 | n/a |
| … with Loki's error text | no base | 3537 | n/a |
| The proxy accepts, Loki rejects | no base | 595 | n/a |
| Loki accepts, the proxy rejects | no base | 0 | n/a |

Repository files sharing runs of 50 tokens with Loki's sources (`test/oracle/loki/similarity-allowlist.json` lists the allowed ones, with why):

| File | Shared | Allowed | Loki file | Note |
|---|---|---|---|---|
| internal/logql/stage\_validate.go | 8 | 8 | pkg/logql/log/fmt.go |  |

</details>

<details><summary>Recorded conformance contracts and subtests</summary>

Existing conformance collector output: declaring unit tests plus the already-running non-race exceptions. This artifact does not add live Loki, VictoriaLogs or Grafana runs. Candidate only; not full Loki compatibility.

| Observed outcome | Declaring parent tests | Subtests |
|---|---|---|
| Passed | 31 | 26 |
| Failed | 0 | 0 |
| Skipped | 0 | 0 |
| Incomplete | 0 | parent completion only |

Declared but not run: 4 parent tests; these are not observed passes or skips.
Counts deduplicate package + full test path across registry links. Parents and children are separate populations; do not add them as independent scenarios.
Recorded revision: 2fe828e0f28871ec6e0a638153fd3c6eccb3a593.

| Package | Full test path | Kind | Outcome | Linked registry items |
|---|---|---|---|---|
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestCompatOptionMatrix | parent | pass | profiles/structured-metadata-keys-per-profile |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestCompatOptionMatrix/style=passthrough/mode=hybrid/emit=false/dotted=accept/browse=auto/indexed=false | subtest | pass | profiles/structured-metadata-keys-per-profile |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestCompatOptionMatrix/style=passthrough/mode=hybrid/emit=false/dotted=accept/browse=auto/indexed=true | subtest | pass | profiles/structured-metadata-keys-per-profile |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestCompatOptionMatrix/style=passthrough/mode=hybrid/emit=false/dotted=accept/browse=off/indexed=false | subtest | pass | profiles/structured-metadata-keys-per-profile |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestCompatOptionMatrix/style=passthrough/mode=hybrid/emit=false/dotted=accept/browse=off/indexed=true | subtest | pass | profiles/structured-metadata-keys-per-profile |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDynamicIdentityWindowCacheReuse | parent | pass | quality/query-range-extent-cache |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestFoldByGroupingEdgeCases | parent | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestFoldByGroupingEdgeCases/avg\_by\_pod\_and\_zone\_is\_the\_series\_themselves/instant=false | subtest | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestFoldByGroupingEdgeCases/avg\_by\_pod\_and\_zone\_is\_the\_series\_themselves/instant=true | subtest | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestFoldByGroupingEdgeCases/avg\_ungrouped/instant=false | subtest | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestFoldByGroupingEdgeCases/avg\_ungrouped/instant=true | subtest | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestLokiRefusalsSendNoVictoriaLogsCall | parent | pass | semantics/error-plan-time-refusals |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowFieldsMineAsWholeRows | parent | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsMemoryRefusalReadsFewerRows | parent | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsMemoryRefusalReadsFewerRows/another\_failure\_is\_not\_retried | subtest | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsMemoryRefusalReadsFewerRows/refused\_400 | subtest | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsMemoryRefusalReadsFewerRows/refused\_400\_by\_the\_shared\_budget\_\(v1.55.0\) | subtest | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsMemoryRefusalReadsFewerRows/refused\_502 | subtest | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsQueryKeepsTheFilter | parent | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestQueryRangeWindow\_LeadWindowCachedAndNearNow | parent | pass | semantics/query-range-window-lead-window |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestQueryRangeWindow\_LeadWindowFillsBeforeFanOut | parent | pass | semantics/query-range-window-lead-window |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestQueryRangeWindow\_LeadWindowFillsBeforeFanOut/dense\_1h,\_two\_windows | subtest | pass | semantics/query-range-window-lead-window |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestQueryRangeWindow\_LeadWindowFillsBeforeFanOut/dense\_24h:\_the\_newest\_window\_holds\_the\_limit | subtest | pass | semantics/query-range-window-lead-window |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestQueryRangeWindow\_LeadWindowFillsBeforeFanOut/dense\_6h | subtest | pass | semantics/query-range-window-lead-window |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestQueryRangeWindow\_LeadWindowFillsBeforeFanOut/eight\_windows:\_the\_prefilter\_counts\_the\_first\_one | subtest | pass | semantics/query-range-window-lead-window |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestQueryRangeWindow\_LeadWindowMatchesLokiDifferential | parent | pass | semantics/query-range-window-lead-window |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestRawMetricRowPrecheck\_RejectsBeforeFetchingRows | parent | pass | limits/raw-metric-row-precheck |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestSeriesAggregationChain | parent | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestSeriesLevelAggregationStaysWithinResponseBudget | parent | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestSeriesLevelAggregationStaysWithinResponseBudget/avg\_\(count\_over\_time\(\{app=&quot;uw&quot;\}\_\[1m\]\)\) | subtest | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestSeriesLevelAggregationStaysWithinResponseBudget/avg\_\(rate\(\{app=&quot;uw&quot;\}\_\[1m\]\)\) | subtest | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestSeriesLevelAggregationStaysWithinResponseBudget/avg\_by\_\(zone\)\_\(count\_over\_time\(\{app=&quot;uw&quot;\}\_\[1m\]\)\) | subtest | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestSeriesLevelAggregationStaysWithinResponseBudget/avg\_by\_\(zone\)\_\(rate\(\{app=&quot;uw&quot;\}\_\[1m\]\)\) | subtest | pass | semantics/non-sum-vector-aggregation-unreduced |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStoredLevelBesideJSONLevelKey | parent | pass | semantics/stored-level-hidden-beside-json-level-key |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStoredLevelBesideJSONLevelKeyMatchesLoki | parent | pass | semantics/stored-level-hidden-beside-json-level-key |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStoresFieldsBesideLine | parent | pass | semantics/stored-level-hidden-beside-json-level-key |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestUnwrapExtentCacheMatchesUncached | parent | pass | quality/query-range-extent-cache |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestUnwrapExtentCacheMatchesUncached/clean | subtest | pass | quality/query-range-extent-cache |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestUnwrapExtentCacheMatchesUncached/nan | subtest | pass | quality/query-range-extent-cache |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestUnwrapExtentCacheMatchesUncached/rejected\_value\_in\_a\_stored\_bucket | subtest | pass | quality/query-range-extent-cache |

Showing 40/57 observed identities; table cells are bounded, while exact full paths and all registry links remain in the [conformance-evidence artifact](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52255068599/artifacts/18035550854). Failures, incomplete parents and skips appear first.

</details>

<details><summary>API contract coverage and regression changes</summary>

Exact Go case outcomes from the existing quality test run. Top-level tests and subtests are separate populations; package + full test name defines identity.

| Observed case outcomes | Base | PR |
|---|---|---|
| top-level pass | 2 | 2 |
| top-level fail | 0 | 0 |
| top-level skip | 3 | 3 |
| subtests pass | 24 | 24 |
| subtests fail | 0 | 0 |
| subtests skip | 3 | 2 |

Showing 6/6 rows.

| Change | Package | Full test name | Population | Base | PR |
|---|---|---|---|---|---|
| newly skipped | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDeleteTombstoneExtraFiltersOnVictoriaLogs | top-level | not present | skip |
| newly skipped | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestErrorLayer\_NoVictoriaLogsLeakMixed/label\_values/mixed:query#5:empty:vl500 | subtests | not present | skip |
| newly skipped | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestOrderedMixedStatsActualRangeMatchesRecordedLoki | top-level | not present | skip |
| newly skipped | github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus | TestRangeAggVLOracle | top-level | not present | skip |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/cmd/proxy | TestAnswerCacheTTLFlagsAndEnv | top-level | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/cache | TestPeerRestore\_ThroughputGate | top-level | skip | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/logql | FuzzDottedNameError/seed#58 | subtests | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | FuzzDetectedLevelMatchesReference/seed#28 | subtests | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | FuzzMetricPointMatchesLegacy/seed#95 | subtests | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | FuzzResponseKeyFencesMatchParsedTree/seed#163 | subtests | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestAnswerCacheTTLExpiresAtTheShortenedTTL/compat\_series\_5s | subtests | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDrilldownRequestBudgets | top-level | skip | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDrilldownSeriesLimitMatchesLoki/loki/v1.49.0/staggered-pods8-q1-range | subtests | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestErrorLayer\_NoVictoriaLogsLeakMixed/label\_values/mixed:query#5:empty:malformed | subtests | skip | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestErrorLayer\_NoVictoriaLogsLeakMixed/query\_range\_json/mixed:query#0:empty:vl500 | subtests | skip | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestFirstLastOverTimeRangeTimestampsLikeLoki/v1.56.0/align=false/on\_a\_step\_edge:\_the\_window&#x27;s\_inclusive\_end/parser=/first\_over\_time/sum/by= | subtests | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestInstantQueryAlwaysHasLokiResultType/backend-400/explore/sum\_by | subtests | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestJSONParserErrorCheckHandlers/raw\_rows\_clean | subtests | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestLogQueryLimitReachesEveryReaderAsAPositiveInteger/hot\_and\_cold/backward/zero\_then\_a\_value | subtests | pass | not present |
| removed | github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestMetadataNegativeTTL\_RisesWithDiskAndWriteThroughMinimums/no\_disk\_and\_no\_peers | subtests | pass | not present |

Showing 20/61 rows.

Per-package covered/total instrumented statements; missing packages or snapshots have no coverage delta. Coverage changes also reflect changes in the statement denominator.

| Package | Base covered/total | PR covered/total | Change |
|---|---|---|---|
| github.com/ReliablyObserve/Loki-VL-proxy/cmd/configdoc | 0/26 (0.00%) | 0/26 (0.00%) | +0.00 pp |
| github.com/ReliablyObserve/Loki-VL-proxy/cmd/healthcheck | 0/9 (0.00%) | 0/9 (0.00%) | +0.00 pp |
| github.com/ReliablyObserve/Loki-VL-proxy/cmd/proxy | 1374/1517 (90.57%) | 1374/1517 (90.57%) | +0.00 pp |
| github.com/ReliablyObserve/Loki-VL-proxy/cmd/rules-migrate | 37/42 (88.10%) | 37/42 (88.10%) | +0.00 pp |
| github.com/ReliablyObserve/Loki-VL-proxy/cmd/validate\_check | 0/19 (0.00%) | 0/19 (0.00%) | +0.00 pp |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/cache | 5542/6118 (90.59%) | 5548/6118 (90.68%) | +0.10 pp |

Showing 6/6 rows.

Declared conformance inventory, not full runtime compatibility. Registry states describe the checked-in contract and proof links; these counts do not certify that every endpoint, version or workload ran successfully.

Loki surface version: v3.7.7 → v3.7.7.

Read API scope: write endpoints are excluded and deletion management is reported separately. POST query transports remain reads. Mixed rule endpoints retain their read methods after registry exclusions. Deprecated read aliases are excluded by owner scope decision; this changes the denominator without proving a compatibility gain.

| Declared endpoint inventory | Base (read API) | PR (read API) | Change |
|---|---|---|---|
| Read endpoints: declared total | 27 | 27 | +0 |
| Read endpoints: declared implemented | 25 | 25 | +0 |
| Read endpoints: linked differential tests | 19 | 19 | +0 |
| Read endpoints: declared proven | 12 | 12 | +0 |

Showing 4/4 rows.

| Outside the read endpoint score | Base | PR | Change |
|---|---|---|---|
| Write-only endpoints excluded | 2 | 2 | +0 |
| Deprecated read aliases excluded | 5 | 5 | +0 |
| Deletion management: declared total | 1 | 1 | +0 |
| Deletion management: declared implemented | 1 | 1 | +0 |
| Deletion management: linked differential tests | 0 | 0 | +0 |
| Deletion management: declared proven | 0 | 0 | +0 |

Showing 6/6 rows.

| Declared track states | Base | PR | Change |
|---|---|---|---|
| behaviours: gap | 3 | 3 | +0 |
| behaviours: not-applicable | 0 | 0 | +0 |
| behaviours: partial | 29 | 29 | +0 |
| behaviours: proven | 12 | 12 | +0 |
| behaviours: unknown | 0 | 0 | +0 |
| behaviours: waived | 0 | 0 | +0 |
| translations: gap | 0 | 0 | +0 |
| translations: not-applicable | 0 | 0 | +0 |
| translations: partial | 2 | 2 | +0 |
| translations: proven | 0 | 0 | +0 |
| translations: unknown | 0 | 0 | +0 |
| translations: waived | 0 | 0 | +0 |

Showing 12/12 rows.

| Declared gaps / error layer | Base | PR | Change |
|---|---|---|---|
| Declared gaps: open | 269 | 269 | +0 |
| Declared gaps: fixed | 321 | 322 | +1 |
| Declared gaps: documented | 22 | 22 | +0 |
| Declared gaps: owner-kept | 9 | 9 | +0 |
| Declared gaps: upstream | 8 | 8 | +0 |
| Known error-layer leak cells | 0 | 0 | +0 |
| Known error-layer leak links | 0 | 0 | +0 |

Showing 7/7 rows.

| Declared item | Transition | Base state | PR state |
|---|---|---|---|
| case:quality/vl-surface-scan-go | removed | fixed | not present |
| case:semantics/error-layer-cancel-deadline | removed | fixed | not present |
| case:semantics/keep-matcher-unwrap-series | removed | open | not present |
| case:semantics/logfmt-keep-empty-json-token-labels | removed | open | not present |
| case:semantics/parsed-unwrap-vector-fold-values-residual | removed | open | not present |
| case:semantics/root-list-structured-metadata-series | removed | open | not present |
| case:semantics/topk-first-argument-error-text | removed | fixed | not present |
| case:semantics/unwrap-error-derived-label-filter-ahead | removed | open | not present |
| case:semantics/without-over-inner-aggregation-collapses | removed | fixed | not present |
| case:quality/unwrap-query-range-extent-cache | added | not present | fixed |
| case:semantics/error-layer-backend-text | added | not present | open |
| case:semantics/keep-leaves-labels-loki-drops | added | not present | fixed |
| case:semantics/logfmt-keep-empty-empty-label-output-merge | added | not present | fixed |
| case:semantics/parsed-key-sum-skips-logfmt | added | not present | fixed |
| case:semantics/reserved-field-name-case-outbound | added | not present | fixed |
| case:semantics/topk-bottomk-without-strips-label | added | not present | fixed |
| case:semantics/unwrap-duration-seconds | added | not present | fixed |
| case:semantics/without-nested-under-aggregation | added | not present | fixed |

Showing 18/18 rows.

Selected smoke component checks against the candidate backend only. Both quality snapshot invocations share that backend image, so these checks provide no runtime comparison between revisions. Use the real workload A/B evidence for separately built revisions. This is a small contract sample, not the full declared inventory or version matrix.

| Track | Component | PR passing |
|---|---|---|
| drilldown | detected\_fields | 11/11 (100.00%) |
| drilldown | label\_values | 1/1 (100.00%) |
| drilldown | level\_volume | 2/2 (100.00%) |
| drilldown | patterns | 1/1 (100.00%) |
| drilldown | service\_logs | 1/1 (100.00%) |
| drilldown | service\_selection | 1/1 (100.00%) |
| loki | label\_values | 2/2 (100.00%) |
| loki | labels | 4/4 (100.00%) |
| loki | metrics | 2/2 (100.00%) |
| loki | otel | 1/1 (100.00%) |
| loki | query\_range | 1/1 (100.00%) |
| loki | series | 1/1 (100.00%) |
| vl | detected\_fields | 4/4 (100.00%) |
| vl | field\_values | 3/3 (100.00%) |
| vl | index\_stats | 1/1 (100.00%) |
| vl | stream\_translation | 1/1 (100.00%) |
| vl | synthetic\_labels | 1/1 (100.00%) |
| vl | volume\_range | 1/1 (100.00%) |

Showing 18/18 rows.

</details>

<details><summary>Broader API and Grafana execution scopes</summary>

Existing CI job logs, verified against the tested revision. Candidate only: these scopes have no paired base run here. Go counts include top-level cases and subtests; repeated identities count once and a failed repeat stays failed. Playwright invocations remain separate. Do not sum profiles as independent API coverage. Failed jobs can contain only partial observed populations.

| CI source / scope | Evidence | Passing | Failing | Skipped | Go pass parent / child | Flaky / interrupted / not run | Logged stack / note |
|---|---|---|---|---|---|---|---|
| ci / e2e-compat \(drilldown\) | available | 4 | 0 | 0 | 2 / 2 | not recorded | PROXY\_IMAGE=loki-vl-proxy:e2e-ci |
| ci / e2e-fleet \(rf2\) | available | 2 | 0 | 0 | 2 / 0 | not recorded | PROXY\_IMAGE=loki-vl-proxy:fleet-ci |
| ci / e2e-ui \(explore-core\) / invocation 1 | available | 12 | 0 | 0 | — | 0 / 0 / 0 | PROXY\_IMAGE=loki-vl-proxy:e2e-ui |
| drilldown / drilldown-grafana-pr-matrix \(12.4.14, previous\_smoke, true, 2.6.0, ^\(TestGrafanaDatasourceCatalog... | available | 1 | 0 | 0 | 1 / 0 | not recorded | LOKI\_IMAGE=grafana/loki:3.7.10, VICTORIALOGS\_IMAGE=victoriametrics/victoria-logs:v1.56.0, GRAFANA\_IMAGE=grafana/grafana:12.4.14, PROXY\_IMAGE=loki-vl-proxy:compat-drilldown |
| drilldown / drilldown-pinned-runtime | available | 1 | 0 | 0 | 1 / 0 | not recorded | LOKI\_IMAGE=grafana/loki:3.7.10, VICTORIALOGS\_IMAGE=victoriametrics/victoria-logs:v1.56.0, GRAFANA\_IMAGE=grafana/grafana:13.3.1, PROXY\_IMAGE=loki-vl-proxy:compat-drilldown |
| loki / loki-pinned | available | 7 | 0 | 0 | 1 / 6 | not recorded | LOKI\_IMAGE=grafana/loki:3.7.10, VICTORIALOGS\_IMAGE=victoriametrics/victoria-logs:v1.56.0, GRAFANA\_IMAGE=grafana/grafana:13.3.1, PROXY\_IMAGE=loki-vl-proxy:compat-loki |
| vl / vl-pinned | available | 1 | 0 | 0 | 1 / 0 | not recorded | LOKI\_IMAGE=grafana/loki:3.7.10, VICTORIALOGS\_IMAGE=victoriametrics/victoria-logs:v1.56.0, GRAFANA\_IMAGE=grafana/grafana:13.3.1, PROXY\_IMAGE=loki-vl-proxy:compat-vl |

Showing 7/7 scopes; source links are above.

</details>

<details><summary>Real workload A/B: base, PR and Loki</summary>

Selected shape × range × Loki profile rows; not the complete workload baseline.

| Profile / shape / range | Base cold / warm p50 | PR cold / warm p50 / p95 | Loki cold / warm p50 | Result vs Loki |
|---|---|---|---|---|
| aligned / json volume no filters / 1h | 141 ms / 9 ms | 123 ms / 12 ms / 16 ms | 1069 ms / 65 ms | same; same |
| aligned / stream-label count by app / 1h | 75 ms / 9 ms | 60 ms / 9 ms / 16 ms | 731 ms / 33 ms | same; same |
| aligned / topk rate by app / 1h | 17 ms / 16 ms | 17 ms / 17 ms / 17 ms | 944 ms / 90 ms | same; same |
| loki-defaults / logs plain / 1h | 34 ms / 25 ms | 36 ms / 22 ms / 26 ms | 66 ms / 41 ms | same; same |
| loki-defaults / logs \| json / 1h | 40 ms / 37 ms | 56 ms / 40 ms / 49 ms | 61 ms / 58 ms | same; same |
| loki-defaults / json volume no filters / 1h | 132 ms / 7 ms | 125 ms / 7 ms / 8 ms | 767 ms / 70 ms | same; same |
| aligned / J1 json no-error count by service\_name, one service / 1h | 127 ms / 26 ms | 118 ms / 17 ms / 17 ms | 220 ms / 63 ms | same; same |
| loki-defaults / J1 json no-error count by service\_name, one service / 1h | 115 ms / 7 ms | 97 ms / 6 ms / 9 ms | 139 ms / 28 ms | same; same |

Showing 8/8 rows; full details remain in the linked A/B artifact/comment. † Loki's cache answered cold; not a computed cold comparison. Not-like-for-like rows are not speedup proof.

| Profile / shape / range | VL sampled max CPU, base | VL sampled max CPU, PR | VL sampled max CPU, Loki pass |
|---|---|---|---|
| aligned / json volume no filters / 1h | 53.91% | 53.91% | 53.91% |
| aligned / stream-label count by app / 1h | 19.38% | 19.38% | 19.38% |
| aligned / topk rate by app / 1h | 3.37% | 3.37% | 3.37% |
| loki-defaults / logs plain / 1h | 3.16% | 3.16% | 3.16% |
| loki-defaults / logs \| json / 1h | 37.03% | 37.03% | 37.03% |
| loki-defaults / json volume no filters / 1h | 42.91% | 42.91% | 42.91% |
| aligned / J1 json no-error count by service\_name, one service / 1h | 45.91% | 45.91% | 45.91% |
| loki-defaults / J1 json no-error count by service\_name, one service / 1h | 41.81% | 41.81% | 41.81% |

Docker CPU percentages sampled within ±1.5s of each request, maximum across that row's runs. Overlapping work and background activity can contribute; these are not query-attributable CPU seconds. This summary's zero may also mean missing samples.

</details>

<details><summary>Visual proofs and regressions</summary>

Failures: none
Missing captures: none
See the linked Visual smoke source for main / PR / Loki montages, targeted fixes and general controls. Pixel changes alone are warnings, not compatibility proof.

</details>

<details><summary>Distributed cache: candidate only</summary>

Current PR candidate only. RF1/RF2 are different configurations, not main/PR comparison. First/repeat populations follow each fleet phase; first is not always cold VL.

| RF / phase / layer / replica | First p50 / p95 ms | Repeat p50 / p95 ms | VL calls | Peer hits / errors |
|---|---|---|---|---|
| 1 / cross\_peer\_read / stats\_extent / proxy-a | 4.906 / 4.906 | 0.486 / 0.494 | 1 | 0 / 0 |
| 1 / cross\_peer\_read / stats\_extent / proxy-b | 1.786 / 2.502 | 0.388 / 0.455 | 0 | 3 / 0 |
| 1 / cross\_peer\_read / stats\_extent / proxy-c | 0.731 / 3.89 | 0.315 / 0.398 | 0 | 4 / 0 |
| 1 / cross\_peer\_read / query\_steps / proxy-a | 8.983 / 13.146 | 0.376 / 0.463 | 3 | 0 / 0 |
| 1 / cross\_peer\_read / query\_steps / proxy-b | 1.363 / 2.82 | 0.374 / 0.53 | 1 | 14 / 0 |
| 1 / cross\_peer\_read / query\_steps / proxy-c | 1.106 / 2.706 | 0.34 / 0.391 | 1 | 11 / 0 |
| 2 / cross\_peer\_read / stats\_extent / proxy-a | 7.611 / 7.611 | 0.685 / 0.928 | 1 | 0 / 0 |
| 2 / cross\_peer\_read / stats\_extent / proxy-b | 2.987 / 5.526 | 0.648 / 0.688 | 0 | 4 / 0 |
| 2 / cross\_peer\_read / stats\_extent / proxy-c | 1.184 / 11.446 | 0.768 / 0.934 | 0 | 0 / 0 |
| 2 / cross\_peer\_read / query\_steps / proxy-a | 9.856 / 24.295 | 0.69 / 0.828 | 3 | 0 / 0 |
| 2 / cross\_peer\_read / query\_steps / proxy-b | 1.905 / 4.075 | 0.685 / 0.881 | 1 | 7 / 0 |
| 2 / cross\_peer\_read / query\_steps / proxy-c | 3.216 / 4.592 | 0.69 / 0.731 | 1 | 8 / 0 |

Showing 12/12 layer rows; full report in CI artifact.

| RF / phase / replica | Phase seconds / samples | CPU seconds | Peak RSS MiB | End Loki-layer logical RAM / SSD bytes |
|---|---|---|---|---|
| 1 / cross\_peer\_read / proxy-a | 24.5673 / 50 | 1.41842 | 168.219 | 364032 / 126976 |
| 1 / cross\_peer\_read / proxy-b | 24.5673 / 50 | 1.31054 | 146.938 | 318357 / 110592 |
| 1 / cross\_peer\_read / proxy-c | 24.5673 / 50 | 1.26745 | 143.027 | 377311 / 118784 |
| 1 / memory\_lost\_disk\_kept / proxy-a | 8.26297 / 17 | 0.442644 | 162.953 | 379973 / 151552 |
| 1 / memory\_lost\_disk\_kept / proxy-b | 8.26297 / 17 | 0.486098 | 141.215 | 398058 / 126976 |
| 1 / memory\_lost\_disk\_kept / proxy-c | 8.26297 / 17 | 0.408419 | 144.172 | 417882 / 122880 |
| 2 / cross\_peer\_read / proxy-a | 26.7264 / 54 | 2.4579 | 164.934 | 490169 / 225280 |
| 2 / cross\_peer\_read / proxy-b | 26.7264 / 54 | 2.24328 | 150.125 | 363593 / 176128 |
| 2 / cross\_peer\_read / proxy-c | 26.7264 / 54 | 2.16721 | 146.125 | 416461 / 221184 |
| 2 / memory\_lost\_disk\_kept / proxy-a | 9.07653 / 19 | 0.806524 | 165.531 | 599843 / 262144 |
| 2 / memory\_lost\_disk\_kept / proxy-b | 9.07653 / 19 | 0.843522 | 147.109 | 398054 / 184320 |
| 2 / memory\_lost\_disk\_kept / proxy-c | 9.07653 / 19 | 0.747673 | 154.789 | 520224 / 270336 |

CPU seconds are sampled process-counter deltas within a phase, including background activity. RSS peaks belong to each sampled replica, not a simultaneous fleet-wide peak. Occupancy uses Loki-facing l1_memory/l2_disk counters; VL-facing cache occupancy is unmeasured here. Logical cache bytes are not physical disk I/O or process memory. Resources have no main-versus-PR delta.

| RF / phase / layer / replica | Requests | Disk / window hits | Peer misses / backup hits | Fleet VL / background VL calls | Observed VL routes |
|---|---|---|---|---|---|
| 1 / cross\_peer\_read / query\_steps / proxy-a | 2 | 0 / 0 | 12 / 0 | 3 / 0 | /select/logsql/query=1, /select/logsql/stats\_query\_range=2 |
| 1 / cross\_peer\_read / query\_steps / proxy-b | 4 | 0 / 0 | 2 / 0 | 1 / 0 | /select/logsql/stream\_field\_names=1 |
| 1 / cross\_peer\_read / query\_steps / proxy-c | 3 | 0 / 0 | 1 / 0 | 1 / 0 | /select/logsql/stream\_field\_names=1 |
| 1 / cross\_peer\_read / stats\_extent / proxy-a | 3 | 0 / 0 | 5 / 0 | 1 / 0 | /select/logsql/stats\_query\_range=1 |
| 1 / cross\_peer\_read / stats\_extent / proxy-b | 4 | 0 / 0 | 0 / 0 | 0 / 0 | — |
| 1 / cross\_peer\_read / stats\_extent / proxy-c | 4 | 0 / 0 | 0 / 0 | 0 / 0 | — |
| 2 / cross\_peer\_read / query\_steps / proxy-a | 2 | 0 / 0 | 22 / 0 | 3 / 0 | /select/logsql/query=1, /select/logsql/stats\_query\_range=2 |
| 2 / cross\_peer\_read / query\_steps / proxy-b | 4 | 0 / 0 | 2 / 0 | 1 / 0 | /select/logsql/stream\_field\_names=1 |
| 2 / cross\_peer\_read / query\_steps / proxy-c | 3 | 0 / 0 | 1 / 0 | 1 / 0 | /select/logsql/stream\_field\_names=1 |
| 2 / cross\_peer\_read / stats\_extent / proxy-a | 3 | 0 / 0 | 6 / 0 | 1 / 0 | /select/logsql/stats\_query\_range=1 |
| 2 / cross\_peer\_read / stats\_extent / proxy-b | 4 | 0 / 0 | 1 / 0 | 0 / 0 | — |
| 2 / cross\_peer\_read / stats\_extent / proxy-c | 4 | 0 / 0 | 1 / 0 | 0 / 0 | — |

Request-counter sums across each shown phase/layer/replica, including first and repeat requests. Showing 12/12 groups, disk-loss/restart and owner-loss phases first. Fleet VL calls exclude background calls; background is listed separately. These counters are not physical disk reads or throughput. Full routes and inventory-unit attribution remain in the artifact.

| RF / phase / backend container | Phase seconds / samples | CPU avg / max | Peak container memory MiB |
|---|---|---|---|
| 1 / cross\_peer\_read / fleet-loki | 24.5673 / 6 | 0.411667% / 0.62% | 99.5 |
| 1 / cross\_peer\_read / fleet-vl | 24.5673 / 6 | 1.225% / 3.86% | 32.77 |
| 1 / memory\_lost\_disk\_kept / fleet-loki | 8.26297 / 2 | 0.31% / 0.32% | 99.07 |
| 1 / memory\_lost\_disk\_kept / fleet-vl | 8.26297 / 2 | 1.12% / 2.08% | 24.94 |
| 2 / cross\_peer\_read / fleet-loki | 26.7264 / 7 | 0.585714% / 0.92% | 92.73 |
| 2 / cross\_peer\_read / fleet-vl | 26.7264 / 7 | 1.57429% / 5.17% | 55.32 |
| 2 / memory\_lost\_disk\_kept / fleet-loki | 9.07653 / 2 | 0.57% / 0.59% | 92.7 |
| 2 / memory\_lost\_disk\_kept / fleet-vl | 9.07653 / 2 | 1.665% / 3.16% | 49.39 |

Existing docker stats samples from the candidate fleet's Loki/VL containers; CPU is Docker percentage, not CPU seconds or a main/PR delta. Memory is sampled container usage, not proxy RSS.

</details>

<details><summary>Synthetic handler microbenchmarks</summary>

Synthetic handler elapsed time and allocations; not process CPU, RSS or physical disk I/O. Repeated-sample medians.

| Signal | Base | PR | Delta |
|---|---|---|---|
| Labels cache-bypass allocated bytes | 57 B/op | 57 B/op | 0.0% (stable) |
| Labels cache-bypass allocations | 3 allocs/op | 3 allocs/op | 0.0% (stable) |
| Labels cache-bypass elapsed | 1299 ns/op | 1335 ns/op | +2.8% (stable) |
| Labels cache-hit allocated bytes | 48 B/op | 48 B/op | 0.0% (stable) |
| Labels cache-hit allocations | 3 allocs/op | 3 allocs/op | 0.0% (stable) |
| Labels cache-hit elapsed | 1092 ns/op | 1070 ns/op | -2.0% (stable) |
| QueryRange cache-bypass allocated bytes | 1637 B/op | 1635 B/op | -0.1% (stable) |
| QueryRange cache-bypass allocations | 16 allocs/op | 16 allocs/op | 0.0% (stable) |
| QueryRange cache-bypass elapsed | 4814 ns/op | 4726 ns/op | -1.8% (stable) |
| QueryRange cache-hit allocated bytes | 1584 B/op | 1584 B/op | 0.0% (stable) |
| QueryRange cache-hit allocations | 16 allocs/op | 16 allocs/op | 0.0% (stable) |
| QueryRange cache-hit elapsed | 4241 ns/op | 4174 ns/op | -1.6% (stable) |

Labels follow the existing gate percentage, absolute and low-baseline guards, including pooled-path allowances.

Additional existing CI handler benchmarks (candidate only). No paired base in this artifact; no speedup or regression is inferred. Separate runner/CPU settings from the paired quality samples above. Samples are observed repeats, not statistical confidence.

| Handler / fixture | CPU setting | Samples | Elapsed/op | Allocated B/op | Allocs/op |
|---|---|---|---|---|---|
| LabelKeys\_Scale\_CacheBypass/keys\_10 | 4 | 3 | 5.956 µs | 5061 | 53 |
| LabelKeys\_Scale\_CacheBypass/keys\_100 | 4 | 3 | 5.916 µs | 5063 | 53 |
| LabelKeys\_Scale\_CacheBypass/keys\_1000 | 4 | 3 | 5.879 µs | 5094 | 53 |
| LabelKeys\_Scale\_CacheBypass/keys\_10000 | 4 | 3 | 6.094 µs | 5427 | 54 |
| LabelValues\_Scale\_CacheBypass/values\_10 | 4 | 3 | 6.189 µs | 5254 | 56 |
| LabelValues\_Scale\_CacheBypass/values\_100 | 4 | 3 | 6.229 µs | 5253 | 56 |
| LabelValues\_Scale\_CacheBypass/values\_1000 | 4 | 3 | 6.261 µs | 5262 | 56 |
| LabelValues\_Scale\_CacheBypass/values\_10000 | 4 | 3 | 6.362 µs | 5379 | 57 |
| LabelValues\_Scale\_CacheHit/values\_10 | 4 | 3 | 5.002 µs | 5446 | 58 |
| LabelValues\_Scale\_CacheHit/values\_100 | 4 | 3 | 4.979 µs | 5663 | 58 |
| LabelValues\_Scale\_CacheHit/values\_1000 | 4 | 3 | 5.624 µs | 7567 | 58 |
| LabelValues\_Scale\_CacheHit/values\_10000 | 4 | 3 | 6.826 µs | 19412 | 57 |
| Labels\_CacheHit | 4 | 1 | 935.1 ns | 48 | 3 |
| Patterns\_Scale\_CacheBypass/lines\_100 | 4 | 3 | 4.03944 ms | 7.71813e+06 | 32909 |
| Patterns\_Scale\_CacheBypass/lines\_1000 | 4 | 3 | 25.6152 ms | 2.5705e+07 | 178179 |
| Patterns\_Scale\_CacheBypass/lines\_10000 | 4 | 3 | 384.23 ms | 2.95305e+08 | 1.49024e+06 |
| Patterns\_Scale\_CacheHit/lines\_100 | 4 | 3 | 6.766 µs | 7112 | 88 |
| Patterns\_Scale\_CacheHit/lines\_1000 | 4 | 3 | 13.597 µs | 9774 | 184 |
| Patterns\_Scale\_CacheHit/lines\_10000 | 4 | 3 | 19.816 µs | 12016 | 309 |
| QueryRange\_CacheHit | 4 | 3 | 2.82 µs | 1584 | 16 |

Showing 20/20 candidate cases; all raw samples remain in the linked CI benchmarks artifact.

</details>

<details><summary>CI regression checks</summary>

| Source / check | State | Result |
|---|---|---|
| ci / bench | completed | success |
| ci / conformance | completed | success |
| ci / e2e-compat | completed | success |
| ci / e2e-compat \(drilldown\) | completed | success |
| ci / e2e-fleet | completed | success |
| ci / e2e-fleet \(rf2\) | completed | success |
| ci / e2e-ui \(explore-core\) | completed | success |
| ci / generators-stable | completed | success |
| ci / helm | completed | success |
| ci / image | completed | success |
| ci / lint | completed | success |
| ci / race-sensitive | completed | success |
| ci / scope / scope | completed | success |
| ci / stress-tests | completed | success |
| ci / test | completed | success |
| ci / tuple-contract | completed | success |
| drilldown / drilldown-contract-matrix | completed | skipped |
| drilldown / drilldown-grafana-pr-matrix \(12.4.14, previous\_smoke, true, 2.6.0, ^\(TestGrafanaDatasourceCatalog... | completed | success |
| drilldown / drilldown-grafana-runtime-matrix | completed | skipped |
| drilldown / drilldown-matrix-source | completed | success |
| drilldown / drilldown-pinned-runtime | completed | success |
| drilldown / scope / scope | completed | success |
| loki / loki-matrix | completed | skipped |
| loki / loki-matrix-source | completed | success |
| loki / loki-pinned | completed | success |
| loki / scope / scope | completed | success |
| perf / perf-plan | completed | success |
| perf / perf-smoke | completed | success |
| perf / perf-smoke-shard \(1\) | completed | success |
| perf / scope / scope | completed | success |
| quality / base | completed | success |
| quality / head | completed | success |
| quality / perf | completed | success |
| quality / plan | completed | success |
| quality / report | completed | success |
| quality / scope / scope | completed | success |
| quality / snapshot-compat \(head\) | completed | success |
| quality / snapshot-tests \(head 1\) | completed | success |
| security / Security / runtime | completed | success |
| security / Security / static | completed | success |
| security / scope / scope | completed | success |
| visual / scope / scope | completed | success |
| visual / visual-comment | completed | success |
| visual / visual-plan | completed | success |
| visual / visual-publish | completed | success |
| visual / visual-smoke | completed | success |
| visual / visual-smoke-shard \(0\) | completed | success |
| vl / scope / scope | completed | success |
| vl / vl-matrix | completed | skipped |
| vl / vl-matrix-source | completed | success |
| vl / vl-pinned | completed | success |

Showing 51/51 checks; failed and pending checks first. Full job lists remain in the linked runs.

</details>

Required checks decide merge safety. This report summarizes selected evidence; rendering starts no tests or heavy workloads.
