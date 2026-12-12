---
sidebar_label: E2E Test Infrastructure
description: How to run and extend the E2E compatibility tests against a local Docker Compose stack.
---

# E2E Test Infrastructure Guide

Practical reference for the Loki-VL-proxy end-to-end test suite.

## Quick Start

```bash
# 1. Build the proxy image and start the stack (from the repository root)
cd test/e2e-compat
docker compose up -d --build

# 2. Wait for all services to be ready (timeout 180s)
../../scripts/ci/wait_e2e_stack.sh 180

# 3. Run Go e2e tests from the repository root
cd ../..
go test -v -tags=e2e -timeout=300s -count=1 -run '^TestSetup_IngestLogs$|^TestCompat_' ./test/e2e-compat/

# 4. Run Playwright UI tests: restart the stack with the log generator profile first
(cd test/e2e-compat && docker compose down -v && docker compose --profile ui up -d --build && ../../scripts/ci/wait_e2e_stack.sh 180)
cd test/e2e-ui
npm ci
npx playwright install chromium
npm test
```

CI runs each Go test group on its own fresh stack (see [E2E Compat Groups](#e2e-compat-groups-ciyaml)). Running several groups on one stack re-ingests fixtures, so run `docker compose down -v` before switching groups. Keep the `ui` profile off for Go parity runs: the continuous log generator changes cardinality during comparisons.

### Interactive Fields limits

The conformance stack allows 1,000,000 metric series, matching its reference
Loki. Keep that default when checking whether the Fields tab loads every
distinct value Loki returns. In an existing playground, inspect the running
patterns-autodetect proxy's flags too: an old `PATTERNS_MAX_QUERY_SERIES`
override survives until the container is recreated with the intended setting.

```bash
cd test/e2e-compat
PATTERNS_MAX_QUERY_SERIES=1000000 docker compose --profile ui up -d --no-build loki-vl-proxy-patterns-autodetect log-generator grafana
```

Use the same `PROXY_IMAGE`, project name and override files as the existing
stack when updating it. This command retains data volumes. The setting changes
only the patterns-autodetect proxy; other variants and reference Loki retain
their conformance limits. Do not use a lower override for parity runs that expect
identical limits. An unset variable also selects the 1,000,000-series CI default.
The vmauth variant deliberately keeps 1000 for bounded-result regression tests.

An operator may explicitly lower the patterns limit, for example to 500, when
partial results are acceptable. This reduces the frames Grafana must render;
it cannot provide the complete high-cardinality result. Raising a series limit
does not remove the separate response-byte, sample, concurrency or RAM/SSD bounds.

Below the configured limit, responses remain complete. Above it, Drilldown gets
partial series with Loki's warning; ordinary API clients get Loki's series-limit
error. By default (`-drilldown-series-limit-mode=loki`) the proxy keeps the
series deployed Loki keeps: per split of `-drilldown-series-limit-split-interval`
(Loki's `split_queries_by_interval`, 1h), the ones met first, ending at the step
where the limit trips; with `busiest` it keeps the busiest series over the whole range. A warning is not proof that all values were loaded:
filter the service, field value or time range to inspect a narrower population,
or align the configured limit with the reference Loki. **Show all N expands the
N frames already received; it does not paginate or fetch missing server results.**
The public query `limit` parameter limits log lines, not metric series.

Loki response identities include the effective global or tenant series limit,
including the minimum across federated tenants. A new limit cannot reuse an old
partial or unrestricted answer from RAM, SSD or another replica. Existing VL
bucket data and metadata caches keep their identities. The Fields UI suite
(`drilldown-field-bounds.spec.ts`, `@drilldown-core`) tests both explicit partial
results and complete fixture identities at 15m, 3h, 24h and 48h.

## Stack Architecture

The compose stack at `test/e2e-compat/docker-compose.yml` runs:

| Service | Host Port | Purpose |
|---------|-----------|---------|
| `loki` (Loki 3.7.10) | 13101 | Reference implementation (ground truth) |
| `victorialogs` (VictoriaLogs v1.54.0) | 19428 | Backend for the proxy |
| `vmauth` (vmauth v1.138.0) | (internal) | Auth proxy in front of VictoriaLogs for `loki-vl-proxy-vmauth` |
| `vmauth-ring` (vmauth v1.138.0) | 13200 | Round-robin load balancer across the three peer-ring proxies (cache-tier benchmarks only) |
| `victoriametrics` (VictoriaMetrics v1.119.0) | 18428 | vmalert remote-write target and scrape store for proxy/Loki/VictoriaLogs metrics |
| `vmalert` (vmalert v1.138.0) | 18880 | Alert/rule backend |
| 12 proxy variants | 13100, 13102-13103, 13105-13111, 13150-13151 | See [Proxy Variants](#proxy-variants) |
| `tail-ingress` (nginx 1.27) | 13104 | Nginx reverse proxy for tail WebSocket tests |
| `grafana` (Grafana 13.3.1) | 3002 | UI with all datasources provisioned |
| `log-generator` (profile `ui`) | (none) | Continuous dual-write of multi-service logs to Loki and VictoriaLogs |

The generator gives every line of a live push its own timestamp (at least 1 µs after the previous line), as its backfill does, so Loki and VictoriaLogs never hold lines of one stream at the same instant: Loki keeps such lines in arrival order and VictoriaLogs has no order for them, which would otherwise show up as differences in the patterns miner, `first_over_time`/`last_over_time` and the lines a `limit` cuts. `LOG_DISTINCT_TIMESTAMPS=0` gives all lines of one stream in a push the same timestamp, to produce ties on purpose. The proxy's tie behaviour is pinned by tests that create ties themselves (`TestFirstLastOverTimeTiedSamplesAnswerOneOfTheTiedValues`, `TestPatternStateMinesLinesThatShareATimeOnce`, `TestStreamOrdering_SameNanosecondSortedByMessage`, `TestVLCapability_PatternLinesFilterAndTieOrder`).

Grafana preinstalls `victoriametrics-logs-datasource@0.33.1` and `grafana-lokiexplore-app@3.2.0`.

## Dual-Write Pattern

`pushStream()` in `test/e2e-compat/testdata.go` sends identical data to both backends:

1. **Loki** -- POST to `lokiURL + "/loki/api/v1/push"` with the standard Loki push JSON format (`{"streams": [{"stream": labels, "values": [[ts, line], ...]}]}`)
2. **VictoriaLogs** -- POST to `vlURL + "/insert/jsonline?_stream_fields=..."` with NDJSON where each line includes `_time`, `_msg`, and all labels as fields

This ensures both backends have byte-identical log content. Tests then query Loki (ground truth) and the proxy (translating layer), comparing responses.

The Go tests read their endpoints from environment variables with compose defaults: `LOKI_URL` (`http://localhost:13101`), `PROXY_URL` (`http://localhost:13100`), `PROXY_VMAUTH_URL` (`http://localhost:13109`), `TAIL_PROXY_URL` (`http://localhost:13103`), `TAIL_INGRESS_URL` (`http://localhost:13104`), `TAIL_NATIVE_URL` (`http://localhost:13105`), and `VL_URL` (`http://localhost:19428`).

## Adding a Go E2E Test

1. **Add test data** (if needed) -- add a new `pushStream()` call in `testdata.go` inside `ingestRichTestData()` with appropriate labels and log lines.

2. **Create test function** in `test/e2e-compat/` with `//go:build e2e` tag. Call `ingestRichTestData(t)` to seed data.

3. **Query both endpoints** -- hit `lokiURL` (:13101) and `proxyURL` (:13100) with the same LogQL query, for example with `queryRange()`.

4. **Compare responses** -- assert line counts, result types, or use existing comparison helpers.

5. **Run**: `go test -v -tags=e2e -run '^TestMyFeature_Something$' ./test/e2e-compat/`

6. **Wire it into CI** -- add the test name to one of the group patterns in `.github/workflows/ci.yaml`; tests that match no pattern do not run in CI.

## Adding a Playwright Test

1. **Create spec** in `test/e2e-ui/tests/`. Tag each test (or its `test.describe` title) with a shard tag (e.g., `@explore-core`).

2. **Tag with shard** -- use an existing tag (`@explore-core`, `@explore-tail`, `@drilldown-core`, `@drilldown-mt`, `@explore-ops`, `@explore-mt`, `@regression`, `@comprehensive-ui`) or create a new one.

3. **Add shard to CI** -- if new tag, add to `matrix.shard` in `.github/workflows/ci.yaml` under `e2e-ui`: `{name: "my-shard", command: "--grep @my-shard"}`.

4. **Run locally**: `cd test/e2e-ui && npx playwright test --grep @my-shard` (or `npm run test:headed` for visible browser).

## Adding a Semantics Matrix Case

1. **Add case** to `test/e2e-compat/query-semantics-matrix.json` with fields: `id`, `family`, `endpoint` (`query` or `query_range`), `query`, `expectation`, `expect_result_type`, `compare`, `require_non_empty`.

2. **Register in operations** -- add the case ID to the appropriate operation in `test/e2e-compat/query-semantics-operations.json`, or create a new operation entry with `name`, `category`, and `cases` array.

3. **Verify**: `go test -v -tags=e2e -run '^TestQuerySemanticsMatrix$' ./test/e2e-compat/`

## Proxy Variants

The stack is a Loki-compatibility testing target: the proxies behind the
datasources a user opens in Grafana run the Loki-compatible profile
(`-label-style=underscores -metadata-field-mode=translated`, the default), so
Explore and Logs Drilldown show exactly the label, field and
structured-metadata names Loki shows, and a dotted name in a query is Loki's
parse error. The OTel hybrid and native metadata profiles, which expose the
dotted VictoriaLogs field names on purpose, are separate, explicitly named
datasources. `TestCompat_StackProfilesMatchDatasources` fails CI if that
wiring drifts. `TestCompat_OptionMatrixAgainstStack` also runs every combination of
`-label-style`, `-metadata-field-mode`, `-emit-structured-metadata`,
`-logql-dotted-names`, `-label-browse-extensions` and
`-label-values-indexed-cache` as an in-process proxy against the stack's
VictoriaLogs, plus every variant above, and checks each against Loki.

| Port | Service | Profile (label style / metadata mode) | Label warm-up | Purpose |
|------|---------|---------------------------------------|---------------|---------|
| 13100 | loki-vl-proxy | Loki (underscores / translated) | on | Parity proxy for the Go suites: indexed label-values cache, L2 disk cache, L3 static peer ring (peer-a/peer-b) |
| 13102 | loki-vl-proxy-underscore | Loki (underscores / translated) | on | Backs the Grafana `Loki (via VL proxy)` Explore datasource and its multi-tenant twin; OTel dot-to-underscore tests |
| 13110 | loki-vl-proxy-patterns-autodetect | Loki (underscores / translated) | on | Grafana default datasource (Logs Drilldown); patterns autodetect from queries |
| 13107 | loki-vl-proxy-translated-metadata | Loki (underscores / translated) | off | Dedicated translated-metadata variant for the structured-metadata and line-body tests |
| 13111 | loki-vl-proxy-otel-hybrid | OTel hybrid (underscores / hybrid) | off | Grafana `Loki (via VL proxy OTel hybrid)`: dotted and underscore metadata names, dotted names accepted in queries |
| 13106 | loki-vl-proxy-native-metadata | native (underscores / native) | off | Grafana `Loki (via VL proxy native metadata)`: dotted metadata names |
| 13113 | loki-vl-proxy-raw-limit | Loki (underscores / translated) | off | Raw-row read limits of 256 KiB (`-backend-max-decoded-response-bytes`, `-backend-max-buffered-response-bytes`, `-ordered-json-metric-max-bytes`): a window whose raw read passes them, for the nested-name guard stats test |
| 13108 | loki-vl-proxy-no-metadata | Loki, `-emit-structured-metadata=false` | off | Structured metadata emission disabled |
| 13103 | loki-vl-proxy-tail | Loki (default) | off | Synthetic tail mode, browser origin allowlist |
| 13105 | loki-vl-proxy-tail-native | Loki (default) | off | Native VL tail mode |
| 13109 | loki-vl-proxy-vmauth | Loki (underscores / translated) | off | Backend routed through vmauth; the one variant left at the default `-max-stats-query-series` (1000), for the series-limit e2e cases (every other variant matches the stack Loki's `max_query_series: 1000000`) |
| 13150 | loki-vl-proxy-peer-a | Loki | off | L3 peer ring member (zone-a), cache-tier benchmarks |
| 13151 | loki-vl-proxy-peer-b | Loki | off | L3 peer ring member (zone-b), cache-tier benchmarks |

Every proxy replica warms its labels cache for the 1h/6h/24h/7d presets at
startup and every 75% of `-labels-cache-ttl`; each refresh is a label-name
scan of up to 7 days in VictoriaLogs. Eleven variants doing that against one
VictoriaLogs OOM-killed it, so only the parity proxy and the two
Grafana-facing Loki-mode proxies warm; the others run
`-labels-cache-warm=false`. The peer ring members and the load balancer start
with the stack because the parity proxy lists them in its static ring; a ring
whose members are absent fills the proxy's peer error metrics.

`tail-ingress` (nginx, port 13104) sits in front of `loki-vl-proxy-tail` for WebSocket ingress tests.

## CI Integration

### E2E Compat Groups (ci.yaml)

5 parallel groups under `e2e-compat-group`, each on a fresh stack; the `e2e-compat` job aggregates them:

| Group | Coverage |
|-------|----------|
| `core` | `TestCompat_*`, `TestExtended_*`, `TestChaining_*`, `TestAlertingCompat_*`, Explore HTTP contracts, `TestLokiFunctions_*`, datasource catalog, pinned matrix vs compose |
| `drilldown` | `TestDrilldown_*`, Drilldown cluster/level filter features, Loki/Drilldown/VL track scores |
| `otel-edge` | OTel labels, structured metadata per profile (Loki, OTel hybrid, native, disabled), label dedup/translation, `TestEdge_*`, `TestComplex_*` |
| `tail-multitenancy` | Multitenancy, tail modes, security headers, metrics, gzip, derived fields, concurrent/edge queries |
| `tail-template` | The live tail's template pipeline against Loki's tail frames (history, live, both encodings) |
| `semantics` | Query semantics matrix, operations inventory, `TestLogQL_Exhaustive_*`, `TestPipeline_*`, range metric compatibility, Grafana clickout, missing ops |
| `delete` | A delete through the proxy and through Loki on the same data: hidden at once on every node of the proxy's ring, by Loki within its querier's cache refresh (up to five minutes, waited for), then equal answers; the unfiltered routes keep the rows on both (`TestCompat_DeleteHidesRowsAtOnceLikeLoki`) |

Some `test/e2e-compat` tests match no group pattern (for example `TestOperationsMatrix_*` and `TestPerf_*`); see [Testing](testing.md#e2e-compatibility-matrix) for the list.

### Playwright Shards (ci.yaml)

5 parallel shards under `e2e-ui`, each starting the stack with `docker compose --profile ui up -d --no-build` (the proxy image is built once by the `image` job and loaded by each shard):

| Shard | Command |
|-------|---------|
| `explore-core` | `--grep @explore-core` |
| `regression-datasource` | `--grep @regression`, then `tests/datasource.spec.ts` |
| `drilldown-core-tail` | `--grep '@drilldown-core\|@explore-tail'` |
| `comprehensive-drilldown-mt` | `--grep '@comprehensive-ui\|@drilldown-mt'` |
| `ops-mt` | `--grep '@explore-ops\|@explore-mt'` |

### Compatibility Workflows

`compat-loki.yaml`, `compat-drilldown.yaml` and `compat-vl.yaml` run pinned score jobs (`loki-pinned`, `drilldown-pinned-runtime`, `vl-pinned`) on pull requests and pushes, and weekly matrices over the versions in `test/e2e-compat/compatibility-matrix.json`. The Loki matrix (`cron: 15 3 * * 1`) enforces a 100% Loki compatibility score.

## Debugging

**Grafana UI** -- open http://localhost:3002 (anonymous admin, no login). Twelve datasources are provisioned from `test/e2e-compat/grafana-datasources.yaml`: `Loki (direct)`, nine proxy-backed Loki datasources (`Loki (via VL proxy)`, multi-tenant and patterns autodetect - the Logs Drilldown default - in the Loki-compatible profile; `Loki (via VL proxy OTel hybrid)`; native metadata; live tail, ingress tail, live tail native; vmauth), `VictoriaLogs (direct)`, and `VictoriaMetrics`. Compare `Loki (direct)` with `Loki (via VL proxy)` to see what a Loki user sees.

**Docker logs** (compose service names):
```bash
cd test/e2e-compat
docker compose logs loki-vl-proxy              # main proxy
docker compose logs loki-vl-proxy-underscore   # Explore datasource (Loki-compatible profile)
docker compose logs loki                       # reference Loki
docker compose logs -f victorialogs            # follow VL logs
```

**Re-run a single test**:
```bash
go test -v -tags=e2e -count=1 -run '^TestCompat_QueryRange_LogQuery$' ./test/e2e-compat/
```

**Playwright debug**:
```bash
cd test/e2e-ui
npm run test:headed    # visible browser
npm run test:debug     # step-through debugger
npm run report         # view HTML report after run
```

**Stack health check**:
```bash
curl -s http://127.0.0.1:13100/ready      # proxy
curl -s http://127.0.0.1:13101/ready      # loki
curl -s http://127.0.0.1:19428/health     # victorialogs
curl -s http://127.0.0.1:3002/api/health  # grafana
```

## Version Overrides

Set environment variables before `docker compose up` to override image versions:

| Variable | Default |
|----------|---------|
| `LOKI_IMAGE` | `grafana/loki:3.7.10` |
| `VICTORIALOGS_IMAGE` | `victoriametrics/victoria-logs:v1.54.0` |
| `GRAFANA_IMAGE` | `grafana/grafana:13.3.1` |
| `GRAFANA_PLUGINS_PREINSTALL` | `victoriametrics-logs-datasource@0.33.1,grafana-lokiexplore-app@3.2.0` (Grafana `12.x` needs `grafana-lokiexplore-app@2.6.0`; Drilldown `3.x` requires Grafana `>= 13.2`) |
| `PROXY_IMAGE` | `loki-vl-proxy:e2e-local` |
| `VMAUTH_IMAGE` | `victoriametrics/vmauth:v1.138.0` |
| `VMALERT_IMAGE` | `victoriametrics/vmalert:v1.138.0` |
| `VICTORIAMETRICS_IMAGE` | `victoriametrics/victoria-metrics:v1.119.0` |

```bash
LOKI_IMAGE=grafana/loki:3.6.0 docker compose up -d --build
```

`TestPinnedCompatibilityMatrixMatchesCompose` compares the Loki, VictoriaLogs and Grafana image defaults written in `docker-compose.yml` with `compatibility-matrix.json`; runtime overrides do not change what it checks.
