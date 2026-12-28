<!-- pr-quality-report -->
## PR Quality Report

Compared with the PR base commit; measurements below are scoped to their linked run.

Base 7aa6eb3e398c2a052d0b69d11fac469d4a378150 → PR 54b02560131c6a3511d735a11a0841a8de54aed7; tested merge 55bb985f5ab31ce480b559a65c8ccb7bf00bee7d.

Focus signals:

- Query semantics catalog: 11 cases, 13 parser × depth paths, 2 exact metric-point contracts, 3 exact log-entry contracts, 0 performance-only scenarios; declared coverage, not a live pass count. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126557/attempts/1)
- Pinned Loki query matrix: 5 passed, 0 failed, 0 skipped cases observed in CI. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126557/attempts/1)
- Base test/coverage collection unavailable; no comparison inferred.
- Head test/coverage collection unavailable; no comparison inferred.
- Recorded conformance: 33 passed, 0 failed, 0 skipped, 0 incomplete parent tests; 19 passed, 0 failed, 0 skipped subtests. Linked execution only, not full Loki compatibility. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126537/attempts/1)
- Synthetic handlers: no comparable paired metrics; no improvement inferred. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126473/attempts/1)
- 20 cases from the broader CI handler run (candidate only; no paired base or regression delta). See the synthetic microbenchmark details. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126537/attempts/1)
- Existing CI test evidence: 48 passed, 0 failed, 0 skipped; scope: internal packages \(existing CI artifact\). [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126537/attempts/1)
- Existing CI overall coverage: 84.2105%; candidate only, base comparison unavailable. [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126537/attempts/1)
- Broader API/Grafana execution: 7 scopes with retained test outcomes; 0 contain failing cases, 0 contain skips and 0 report flaky/incomplete cases. Candidate-only proof, not a full compatibility percentage.

Main-versus-PR whole-process CPU, peak RSS, physical SSD throughput/IOPS and per-layer evictions are not measured here. Synthetic allocations and fleet cache occupancy do not substitute for them.

<details><summary>Evidence sources and revision status</summary>

| Source | State | Result | Link | Notes |
|---|---|---|---|---|
| quality | completed | skipped | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126473/attempts/1) |  |
| ci | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126537/attempts/1) |  |
| perf | completed | skipped | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126717/attempts/1) |  |
| visual | completed | skipped | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126563/attempts/1) |  |
| catalog | completed | success | — |  |
| drilldown | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126552/attempts/1) |  |
| loki | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126557/attempts/1) |  |
| security | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126540/attempts/1) |  |
| vl | completed | success | [run](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126556/attempts/1) |  |

Pending, stale, unavailable and skipped sources contribute no measurements.

</details>

<details><summary>Query semantics catalog: base versus PR</summary>

Declared query cases and parser paths in the base and PR source. These counts do not claim execution or parity; the Loki compatibility check supplies live proof.

| Signal | Base | PR | Delta |
|---|---|---|---|
| Registered cases | 11 | 11 | +0 |
| Tracked operations | 6 | 6 | +0 |
| Parser × depth paths | 13 | 13 | +0 |
| Exact metric-point contracts | 2 | 2 | +0 |
| Tie-tolerant ranked-step contracts | 0 | 0 | +0 |
| Exact log-entry contracts | 3 | 3 | +0 |
| Expected client errors | 1 | 1 | +0 |
| Expected server errors | 0 | 0 | +0 |
| Performance scenario definitions | 0 | 0 | +0 |
| Performance scenarios reusing quality cases | 0 | 0 | +0 |
| Performance-only scenarios | 0 | 0 | +0 |

The matrix is the query catalog for quality and later performance scenarios. Visual evidence remains separate.

| Live pinned Loki result | Passed | Failed | Skipped |
|---|---|---|---|
| Matrix cases | 5 | 0 | 0 |

Failing case IDs: none.

</details>

<details><summary>Recorded conformance contracts and subtests</summary>

Existing conformance collector output: declaring unit tests plus the already-running non-race exceptions. This artifact does not add live Loki, VictoriaLogs or Grafana runs. Candidate only; not full Loki compatibility.

| Observed outcome | Declaring parent tests | Subtests |
|---|---|---|
| Passed | 33 | 19 |
| Failed | 0 | 0 |
| Skipped | 0 | 0 |
| Incomplete | 0 | parent completion only |

Declared but not run: 5 parent tests; these are not observed passes or skips.
Counts deduplicate package + full test path across registry links. Parents and children are separate populations; do not add them as independent scenarios.
Recorded revision: 55bb985f5ab31ce480b559a65c8ccb7bf00bee7d.

| Package | Full test path | Kind | Outcome | Linked registry items |
|---|---|---|---|---|
| github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr | TestConstructorsRenderLokiRecordedAnswers | parent | pass | semantics/error-request-validation-parity |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestCompatOptionMatrix | parent | pass | profiles/structured-metadata-keys-per-profile |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestCompatOptionMatrix/style=passthrough/mode=hybrid/emit=false/dotted=accept/browse=auto/indexed=false | subtest | pass | profiles/structured-metadata-keys-per-profile |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestCompatOptionMatrix/style=passthrough/mode=hybrid/emit=false/dotted=accept/browse=auto/indexed=true | subtest | pass | profiles/structured-metadata-keys-per-profile |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestCompatOptionMatrix/style=passthrough/mode=hybrid/emit=false/dotted=accept/browse=off/indexed=false | subtest | pass | profiles/structured-metadata-keys-per-profile |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestCompatOptionMatrix/style=passthrough/mode=hybrid/emit=false/dotted=accept/browse=off/indexed=true | subtest | pass | profiles/structured-metadata-keys-per-profile |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDetectedLevelCacheKeyVersion | parent | pass | severity/recorded-level-table |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDetectedLevelGoldenTable | parent | pass | severity/recorded-level-table |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDetectedLevelGoldenTable/edge/dotted-i-upper | subtest | pass | severity/recorded-level-table |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDetectedLevelGoldenTable/edge/empty-line | subtest | pass | severity/recorded-level-table |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDetectedLevelGoldenTable/edge/json-array-skip | subtest | pass | severity/recorded-level-table |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDetectedLevelGoldenTable/edge/json-empty-string | subtest | pass | severity/recorded-level-table |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestDetectedLevelReferenceMatchesRecordedLoki | parent | pass | severity/recorded-level-table |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestEntryPieces\_Table | parent | pass | semantics/query-stats-shards-empty-pieces |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestLabelFilterReadersMatchTextReaders | parent | pass | semantics/line-format-template-error-keeps-entry |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestLabelFilterReadersMatchTextReaders/real | subtest | pass | semantics/line-format-template-error-keeps-entry |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestLabelFilterReadersMatchTextReaders/shapes | subtest | pass | semantics/line-format-template-error-keeps-entry |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestLineFormatTemplateErrorKeepsEntry | parent | pass | semantics/line-format-template-error-keeps-entry |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestLineFormatTemplateErrorLaterStages | parent | pass | semantics/line-format-template-error-keeps-entry |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestLokiLogHitShards\_AnswerWrittenInChunks | parent | pass | semantics/query-stats-shards-empty-pieces |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestLokiLogHitShards\_Table | parent | pass | semantics/query-stats-shards-empty-pieces |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowFieldsMineAsWholeRows | parent | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsMemoryRefusalReadsFewerRows | parent | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsMemoryRefusalReadsFewerRows/another\_failure\_is\_not\_retried | subtest | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsMemoryRefusalReadsFewerRows/refused\_400 | subtest | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsMemoryRefusalReadsFewerRows/refused\_400\_by\_the\_shared\_budget\_\(v1.55.0\) | subtest | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsMemoryRefusalReadsFewerRows/refused\_502 | subtest | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestPatternRowsQueryKeepsTheFilter | parent | pass | drilldown/patterns-rows-fields |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestQueryRangeSinceSetsTheWindow | parent | pass | semantics/error-request-validation-parity |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestRawMetricRowPrecheck\_RejectsBeforeFetchingRows | parent | pass | limits/raw-metric-row-precheck |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestRequestParamAnswers | parent | pass | semantics/error-request-validation-parity |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStatsExtentCacheKeepsAnswersLargerThanOneEntry | parent | pass | quality/query-range-extent-cache-large-answer |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStatsExtentCacheKeepsAnswersLargerThanOneEntry/a\_split\_over\_one\_entry | subtest | pass | quality/query-range-extent-cache-large-answer |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStatsExtentCacheKeepsAnswersLargerThanOneEntry/answer\_and\_splits\_under\_one\_entry | subtest | pass | quality/query-range-extent-cache-large-answer |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStatsExtentCacheKeepsAnswersLargerThanOneEntry/answer\_over\_one\_entry,\_splits\_under\_it | subtest | pass | quality/query-range-extent-cache-large-answer |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStatsExtentCacheKeepsAnswersLargerThanOneEntry/answer\_over\_the\_read\_bound | subtest | pass | quality/query-range-extent-cache-large-answer |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStatsExtentReadLimit | parent | pass | quality/query-range-extent-cache-large-answer |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStoredSpellingCopiesOnlyWhereStored | parent | pass | semantics/underscore-label-filter-on-stored-dotted-field |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStoredSpellingFilterMatchesLoki | parent | pass | semantics/underscore-label-filter-on-stored-dotted-field |
| github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy | TestStoredSpellingFilterMatchesLoki/fake | subtest | pass | semantics/underscore-label-filter-on-stored-dotted-field |

Showing 40/52 observed identities; table cells are bounded, while exact full paths and all registry links remain in the [conformance-evidence artifact](https://github.com/ReliablyObserve/loki-vl-proxy/actions/runs/52268126537/artifacts/18040077415). Failures, incomplete parents and skips appear first.

</details>

<details><summary>Broader API and Grafana execution scopes</summary>

Existing CI job logs, verified against the tested revision. Candidate only: these scopes have no paired base run here. Go counts include top-level cases and subtests; repeated identities count once and a failed repeat stays failed. Playwright invocations remain separate. Do not sum profiles as independent API coverage. Failed jobs can contain only partial observed populations.

| CI source / scope | Evidence | Passing | Failing | Skipped | Go pass parent / child | Flaky / interrupted / not run | Logged stack / note |
|---|---|---|---|---|---|---|---|
| ci / e2e-compat \(drilldown\) | available | 4 | 0 | 0 | 2 / 2 | not recorded | PROXY\_IMAGE=loki-vl-proxy:e2e-ci |
| ci / e2e-fleet \(rf2\) | available | 2 | 0 | 0 | 2 / 0 | not recorded | PROXY\_IMAGE=loki-vl-proxy:fleet-ci |
| ci / e2e-ui \(comprehensive-drilldown-mt\) / invocation 1 | available | 22 | 0 | 0 | — | 0 / 0 / 0 | PROXY\_IMAGE=loki-vl-proxy:e2e-ui |
| drilldown / drilldown-grafana-pr-matrix \(12.4.14, previous\_smoke, true, 2.6.0, ^\(TestGrafanaDatasourceCatalog... | available | 1 | 0 | 0 | 1 / 0 | not recorded | LOKI\_IMAGE=grafana/loki:3.7.10, VICTORIALOGS\_IMAGE=victoriametrics/victoria-logs:v1.56.0, GRAFANA\_IMAGE=grafana/grafana:12.4.14, PROXY\_IMAGE=loki-vl-proxy:compat-drilldown |
| drilldown / drilldown-pinned-runtime | available | 1 | 0 | 0 | 1 / 0 | not recorded | LOKI\_IMAGE=grafana/loki:3.7.10, VICTORIALOGS\_IMAGE=victoriametrics/victoria-logs:v1.56.0, GRAFANA\_IMAGE=grafana/grafana:13.3.1, PROXY\_IMAGE=loki-vl-proxy:compat-drilldown |
| loki / loki-pinned | available | 7 | 0 | 0 | 1 / 6 | not recorded | LOKI\_IMAGE=grafana/loki:3.7.10, VICTORIALOGS\_IMAGE=victoriametrics/victoria-logs:v1.56.0, GRAFANA\_IMAGE=grafana/grafana:13.3.1, PROXY\_IMAGE=loki-vl-proxy:compat-loki |
| vl / vl-pinned | available | 1 | 0 | 0 | 1 / 0 | not recorded | LOKI\_IMAGE=grafana/loki:3.7.10, VICTORIALOGS\_IMAGE=victoriametrics/victoria-logs:v1.56.0, GRAFANA\_IMAGE=grafana/grafana:13.3.1, PROXY\_IMAGE=loki-vl-proxy:compat-vl |

Showing 7/7 scopes; source links are above.

</details>

<details><summary>Distributed cache: candidate only</summary>

Current PR candidate only. RF1/RF2 are different configurations, not main/PR comparison. First/repeat populations follow each fleet phase; first is not always cold VL.

| RF / phase / layer / replica | First p50 / p95 ms | Repeat p50 / p95 ms | VL calls | Peer hits / errors |
|---|---|---|---|---|
| 1 / cross\_peer\_read / stats\_extent / proxy-a | 6.783 / 6.783 | 0.64 / 0.668 | 1 | 0 / 0 |
| 1 / cross\_peer\_read / stats\_extent / proxy-b | 2.276 / 6.347 | 0.546 / 0.601 | 0 | 3 / 0 |
| 1 / cross\_peer\_read / stats\_extent / proxy-c | 1.139 / 8.339 | 0.564 / 0.85 | 0 | 3 / 0 |
| 1 / cross\_peer\_read / query\_steps / proxy-a | 10.595 / 22.253 | 0.682 / 0.766 | 3 | 0 / 0 |
| 1 / cross\_peer\_read / query\_steps / proxy-b | 1.591 / 5.462 | 0.615 / 1.035 | 1 | 14 / 0 |
| 1 / cross\_peer\_read / query\_steps / proxy-c | 0.981 / 3.568 | 0.633 / 0.719 | 1 | 6 / 0 |
| 2 / cross\_peer\_read / stats\_extent / proxy-a | 7.061 / 7.061 | 0.436 / 0.692 | 1 | 0 / 0 |
| 2 / cross\_peer\_read / stats\_extent / proxy-b | 1.025 / 3.65 | 0.427 / 0.591 | 0 | 0 / 0 |
| 2 / cross\_peer\_read / stats\_extent / proxy-c | 0.87 / 3.569 | 0.441 / 0.533 | 0 | 2 / 0 |
| 2 / cross\_peer\_read / query\_steps / proxy-a | 7.402 / 19.277 | 0.431 / 0.704 | 3 | 0 / 0 |
| 2 / cross\_peer\_read / query\_steps / proxy-b | 0.803 / 4.403 | 0.48 / 0.688 | 1 | 4 / 0 |
| 2 / cross\_peer\_read / query\_steps / proxy-c | 2.113 / 2.456 | 0.446 / 0.543 | 1 | 8 / 0 |

Showing 12/12 layer rows; full report in CI artifact.

| RF / phase / replica | Phase seconds / samples | CPU seconds | Peak RSS MiB | End Loki-layer logical RAM / SSD bytes |
|---|---|---|---|---|
| 1 / cross\_peer\_read / proxy-a | 26.4095 / 53 | 2.27792 | 164.879 | 428729 / 151552 |
| 1 / cross\_peer\_read / proxy-b | 26.4095 / 53 | 2.04943 | 142.809 | 316887 / 110592 |
| 1 / cross\_peer\_read / proxy-c | 26.4095 / 53 | 2.06487 | 147.531 | 334254 / 122880 |
| 1 / memory\_lost\_disk\_kept / proxy-a | 8.99347 / 18 | 0.728607 | 161.73 | 516551 / 180224 |
| 1 / memory\_lost\_disk\_kept / proxy-b | 8.99347 / 18 | 0.773437 | 142.816 | 381266 / 110592 |
| 1 / memory\_lost\_disk\_kept / proxy-c | 8.99347 / 18 | 0.687594 | 154.145 | 350585 / 122880 |
| 2 / cross\_peer\_read / proxy-a | 25.4246 / 51 | 1.9143 | 158.516 | 419205 / 200704 |
| 2 / cross\_peer\_read / proxy-b | 25.4246 / 51 | 1.75579 | 149.219 | 397002 / 200704 |
| 2 / cross\_peer\_read / proxy-c | 25.4246 / 51 | 1.75244 | 149.398 | 413613 / 221184 |
| 2 / memory\_lost\_disk\_kept / proxy-a | 8.74154 / 18 | 0.608962 | 160.293 | 497569 / 225280 |
| 2 / memory\_lost\_disk\_kept / proxy-b | 8.74154 / 18 | 0.67308 | 149.309 | 396528 / 237568 |
| 2 / memory\_lost\_disk\_kept / proxy-c | 8.74154 / 18 | 0.577599 | 156.898 | 517747 / 270336 |

CPU seconds are sampled process-counter deltas within a phase, including background activity. RSS peaks belong to each sampled replica, not a simultaneous fleet-wide peak. Occupancy uses Loki-facing l1_memory/l2_disk counters; VL-facing cache occupancy is unmeasured here. Logical cache bytes are not physical disk I/O or process memory. Resources have no main-versus-PR delta.

| RF / phase / layer / replica | Requests | Disk / window hits | Peer misses / backup hits | Fleet VL / background VL calls | Observed VL routes |
|---|---|---|---|---|---|
| 1 / cross\_peer\_read / query\_steps / proxy-a | 2 | 0 / 0 | 13 / 0 | 3 / 0 | /select/logsql/query=1, /select/logsql/stats\_query\_range=2 |
| 1 / cross\_peer\_read / query\_steps / proxy-b | 4 | 0 / 0 | 2 / 0 | 1 / 0 | /select/logsql/stream\_field\_names=1 |
| 1 / cross\_peer\_read / query\_steps / proxy-c | 3 | 0 / 0 | 1 / 0 | 1 / 0 | /select/logsql/stream\_field\_names=1 |
| 1 / cross\_peer\_read / stats\_extent / proxy-a | 3 | 0 / 0 | 4 / 0 | 1 / 0 | /select/logsql/stats\_query\_range=1 |
| 1 / cross\_peer\_read / stats\_extent / proxy-b | 4 | 0 / 0 | 1 / 0 | 0 / 0 | — |
| 1 / cross\_peer\_read / stats\_extent / proxy-c | 4 | 0 / 0 | 0 / 0 | 0 / 0 | — |
| 2 / cross\_peer\_read / query\_steps / proxy-a | 2 | 0 / 0 | 20 / 0 | 3 / 0 | /select/logsql/query=1, /select/logsql/stats\_query\_range=2 |
| 2 / cross\_peer\_read / query\_steps / proxy-b | 4 | 0 / 0 | 2 / 0 | 1 / 0 | /select/logsql/stream\_field\_names=1 |
| 2 / cross\_peer\_read / query\_steps / proxy-c | 3 | 0 / 0 | 1 / 0 | 1 / 0 | /select/logsql/stream\_field\_names=1 |
| 2 / cross\_peer\_read / stats\_extent / proxy-a | 3 | 0 / 0 | 5 / 0 | 1 / 0 | /select/logsql/stats\_query\_range=1 |
| 2 / cross\_peer\_read / stats\_extent / proxy-b | 4 | 0 / 0 | 1 / 0 | 0 / 0 | — |
| 2 / cross\_peer\_read / stats\_extent / proxy-c | 4 | 0 / 0 | 1 / 0 | 0 / 0 | — |

Request-counter sums across each shown phase/layer/replica, including first and repeat requests. Showing 12/12 groups, disk-loss/restart and owner-loss phases first. Fleet VL calls exclude background calls; background is listed separately. These counters are not physical disk reads or throughput. Full routes and inventory-unit attribution remain in the artifact.

| RF / phase / backend container | Phase seconds / samples | CPU avg / max | Peak container memory MiB |
|---|---|---|---|
| 1 / cross\_peer\_read / fleet-loki | 26.4095 / 7 | 0.454286% / 0.53% | 76.6 |
| 1 / cross\_peer\_read / fleet-vl | 26.4095 / 7 | 2.75% / 6.15% | 33.61 |
| 1 / memory\_lost\_disk\_kept / fleet-loki | 8.99347 / 2 | 0.46% / 0.46% | 76.86 |
| 1 / memory\_lost\_disk\_kept / fleet-vl | 8.99347 / 2 | 1.63% / 3.11% | 31.16 |
| 2 / cross\_peer\_read / fleet-loki | 25.4246 / 6 | 0.455% / 0.5% | 81.51 |
| 2 / cross\_peer\_read / fleet-vl | 25.4246 / 6 | 2.19% / 3.54% | 60.21 |
| 2 / memory\_lost\_disk\_kept / fleet-loki | 8.74154 / 2 | 0.5% / 0.54% | 82.12 |
| 2 / memory\_lost\_disk\_kept / fleet-vl | 8.74154 / 2 | 1.64% / 3.03% | 53.66 |

Existing docker stats samples from the candidate fleet's Loki/VL containers; CPU is Docker percentage, not CPU seconds or a main/PR delta. Memory is sampled container usage, not proxy RSS.

</details>

<details><summary>Synthetic handler microbenchmarks</summary>

Synthetic handler elapsed time and allocations; not process CPU, RSS or physical disk I/O. Repeated-sample medians.

Labels follow the existing gate percentage, absolute and low-baseline guards, including pooled-path allowances.
Paired base/PR measurements unavailable.

Additional existing CI handler benchmarks (candidate only). No paired base in this artifact; no speedup or regression is inferred. Separate runner/CPU settings from the paired quality samples above. Samples are observed repeats, not statistical confidence.

| Handler / fixture | CPU setting | Samples | Elapsed/op | Allocated B/op | Allocs/op |
|---|---|---|---|---|---|
| LabelKeys\_Scale\_CacheBypass/keys\_10 | 4 | 3 | 10.792 µs | 5046 | 53 |
| LabelKeys\_Scale\_CacheBypass/keys\_100 | 4 | 3 | 11.089 µs | 5051 | 53 |
| LabelKeys\_Scale\_CacheBypass/keys\_1000 | 4 | 3 | 10.866 µs | 5108 | 53 |
| LabelKeys\_Scale\_CacheBypass/keys\_10000 | 4 | 3 | 11.49 µs | 5719 | 54 |
| LabelValues\_Scale\_CacheBypass/values\_10 | 4 | 3 | 11.292 µs | 5236 | 56 |
| LabelValues\_Scale\_CacheBypass/values\_100 | 4 | 3 | 11.463 µs | 5239 | 56 |
| LabelValues\_Scale\_CacheBypass/values\_1000 | 4 | 3 | 11.405 µs | 5253 | 56 |
| LabelValues\_Scale\_CacheBypass/values\_10000 | 4 | 3 | 12.06 µs | 5480 | 57 |
| LabelValues\_Scale\_CacheHit/values\_10 | 4 | 3 | 9.167 µs | 5462 | 58 |
| LabelValues\_Scale\_CacheHit/values\_100 | 4 | 3 | 9.298 µs | 5705 | 58 |
| LabelValues\_Scale\_CacheHit/values\_1000 | 4 | 3 | 9.616 µs | 7809 | 58 |
| LabelValues\_Scale\_CacheHit/values\_10000 | 4 | 3 | 12.434 µs | 24062 | 57 |
| Labels\_CacheHit | 4 | 1 | 1.477 µs | 48 | 3 |
| Patterns\_Scale\_CacheBypass/lines\_100 | 4 | 3 | 8.46183 ms | 7.74043e+06 | 32931 |
| Patterns\_Scale\_CacheBypass/lines\_1000 | 4 | 3 | 53.7968 ms | 2.5814e+07 | 178234 |
| Patterns\_Scale\_CacheBypass/lines\_10000 | 4 | 3 | 703.781 ms | 2.95425e+08 | 1.49024e+06 |
| Patterns\_Scale\_CacheHit/lines\_100 | 4 | 3 | 14.606 µs | 6924 | 84 |
| Patterns\_Scale\_CacheHit/lines\_1000 | 4 | 3 | 25.47 µs | 8420 | 141 |
| Patterns\_Scale\_CacheHit/lines\_10000 | 4 | 3 | 39.565 µs | 10759 | 260 |
| QueryRange\_CacheHit | 4 | 3 | 5.292 µs | 1584 | 16 |

Showing 20/20 candidate cases; all raw samples remain in the linked CI benchmarks artifact.

</details>

<details><summary>CI regression checks</summary>

| Source / check | State | Result |
|---|---|---|
| ci / bench | completed | success |
| ci / conformance | completed | success |
| ci / docker | completed | success |
| ci / e2e-compat | completed | success |
| ci / e2e-compat \(drilldown\) | completed | success |
| ci / e2e-fleet | completed | success |
| ci / e2e-fleet \(rf2\) | completed | success |
| ci / e2e-ui \(comprehensive-drilldown-mt\) | completed | success |
| ci / generators-stable | completed | success |
| ci / helm | completed | success |
| ci / image | completed | success |
| ci / lint | completed | success |
| ci / metric-replay-shard \(6\) | completed | success |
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
| perf / perf-plan | completed | skipped |
| perf / perf-smoke | completed | skipped |
| perf / perf-smoke-shard \($\{\{ matrix.shard \}\}\) | completed | skipped |
| perf / scope / scope | completed | success |
| quality / base | completed | skipped |
| quality / head | completed | skipped |
| quality / perf | completed | skipped |
| quality / plan | completed | skipped |
| quality / report | completed | skipped |
| quality / scope / scope | completed | success |
| quality / snapshot-compat \($\{\{ matrix.tree \}\}\) | completed | skipped |
| quality / snapshot-tests \($\{\{ matrix.tree \}\} $\{\{ matrix.shard \}\}\) | completed | skipped |
| security / Security / runtime | completed | success |
| security / Security / static | completed | success |
| security / scope / scope | completed | success |
| visual / scope / scope | completed | success |
| visual / visual-comment | completed | skipped |
| visual / visual-plan | completed | skipped |
| visual / visual-publish | completed | skipped |
| visual / visual-smoke | completed | skipped |
| visual / visual-smoke-shard \($\{\{ matrix.shard \}\}\) | completed | skipped |
| vl / scope / scope | completed | success |
| vl / vl-matrix | completed | skipped |
| vl / vl-matrix-source | completed | success |
| vl / vl-pinned | completed | success |

Showing 52/52 checks; failed and pending checks first. Full job lists remain in the linked runs.

</details>

No data (sections omitted): Coverage and tests (test count and coverage were not collected); API contract coverage and regression changes (no test outcomes, coverage or declared inventory in either snapshot).

Required checks decide merge safety. This report summarizes selected evidence; rendering starts no tests or heavy workloads.
