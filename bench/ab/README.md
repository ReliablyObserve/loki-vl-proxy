# A/B performance and parity reports

Every performance-relevant pull request carries two proofs: the change is
visible (the shapes it targets got faster or stopped failing) and nothing else
degraded (a fixed control set is unchanged). This directory holds the tooling
and the saved results, so each run can be compared with the ones before it.

Both proofs also run on their own: a small A/B smoke on every pull request
that touches runtime Go code or module dependencies (a sticky comment with the
table), and a full run
from `main` every day whose results and history are committed through a bot
pull request. See [Automation](#automation).

Release metadata, documentation, CI, tests, Helm charts and harness-only PRs skip
the A/B stack. Their unit/static checks remain active. The product-evidence scope
is independent of the broader CI lanes: forcing full CI or a baseline does not
turn an infrastructure-only diff into a product comparison.

The current result signatures compare aggregate fingerprints. Metric sum
tolerance requires the same series signature and point count, including ranked
answers; missing points are differences even when their sums match. These
fingerprints do not establish equality of every label, timestamp, sample value
or log line. Required runtime cells additionally compare their complete first
answers through the shared parity comparator, with independent confirmation
and refresh receipts; ordinary reports retain the fingerprint contract.

For detected fields and labels the fingerprint compares sorted names in
`fields` and `detectedLabels`. When a response also supplies `data`, it must
match the named list. An empty object represents an empty list only on
`/detected_fields`. The full comparison still checks the returned attributes,
including parser names, JSON paths and cardinalities. The registry tracks
these checks under `quality/detected-metadata-signatures`.

Results are compared with Loki only on the runs Loki computed. Each run moves the
window back a minute, and from run 1 on Loki's results cache usually answers the
request whole from the extents of the runs before it (its own counters: every
`entriesRequested` found). Those put-together answers are no reference: they can
hold a step twice with other ranked members (a `topk(5, …)` answer with more than
5 series at a step) or lose a step's sample. The summary (`perfreport summarize`) leaves out a Loki run its
results cache answered whole, and a ranked (`topk`/`bottomk`) Loki run with more
points than k per step (`ranked_max_points`, which `perf_matrix.py` writes on
every ranked row), and counts both under `reference_skipped`. A run the cache
answered in part is still compared. A row with no computed Loki run has no result
verdict (`n/a`), so it neither enters nor leaves the ratchet. Timing is not
affected.

| file | purpose |
|---|---|
| `shapes.json` | Named query sets and ranges. `control` is the shared no-degradation set; add a set per change. Shapes marked `"smoke": true` run on every code change. |
| `perf_matrix.py` | Runs a set against two or more proxy builds and Loki direct, interleaved, and writes raw rows. No target gets a `Cache-Control` header; `--refresh-s` runs the windows forward like a dashboard refresh; `--flush-before-run0 http://HOST:ADMIN_PORT/admin/cache/flush` (repeatable, token from `$AB_ADMIN_TOKEN`) empties a proxy's cache tiers (memory and disk: responses, kept stats buckets, parse-risk verdicts) before run 0 of every shape and range, so run 0 is that proxy's cold first request. A request does not wait for the VictoriaLogs CPU sampler (`docker stats` runs in its own thread; each row's `vl_cpu_*` is read from its samples after the loop), and Loki is asked once about a shape and range it times out on: its later runs are not sent and their rows repeat the timeout marked `"skipped": "loki_timeout"` (the raw file lists the first ones under `timeouts`; `--known-timeouts RAW.json` carries them into the refresh and confirm passes). In a runtime-proof pass (`--range-plan`) the answer of such a Loki query_range is stitched for every run, timed out or not sent: Loki is asked the run's window in consecutive pieces of the same grid (`stitch_plan`: pieces of Loki's own 1 h split interval, of 15 minutes for a window shorter than 3 h so the whole-request check below has its two pieces, each starting one step after the previous one ends, the first at the window's start and the last at its end), one after another, and the answers are joined per label set (`"stitched"` on the row). Only the answer comes from the pieces: the row's status and seconds stay the timeout's, so no Loki timing is compared for it. The original window's stitched reference needs every piece computed by Loki (a piece its results cache answered whole is read again, all pieces with a correctness spelling and `no-cache`), and a whole-request check: Loki's whole answer of the two pieces around the middle cut, itself a correctness read, must equal the stitched points of that window. `pr_smoke.py` recomputes the pieces from the window and accepts Loki's timeout status only when every run of every pass was stitched and the stitched proof holds. `--pause SECONDS` (default 0) waits after every request. |
| `perfreport` (`test/perf/cmd/perfreport`) | `summarize` turns raw rows into a compact table and a summary JSON; `compare` diffs two summaries. The Go port of `report.py summarize` and `compare`, byte for byte; `report.py` keeps the helpers `perf_matrix.py` and `pr_smoke.py` import until they are ported, and a Go test holds its summarize and compare to the same bytes on the same inputs. |
| `selection.py` | Picks the shapes a change needs from the files it touches, through the registry. `--check` is part of the conformance gate. |
| `stack.py` | A fresh Loki + VictoriaLogs stack under its own compose project and ports, seeded with a fixed window of the log generator's data; proxy builds run as host processes with the stack proxy's flags, set for the Loki profile (see [Like for like](#like-for-like-the-two-loki-profiles)). |
| `docker-compose.ab-loki-defaults.yml` | The A/B-only overlay that gives the stack's Loki its own defaults for `align_queries_with_step` and `max_cache_freshness_per_query` (the `loki-defaults` profile). The shared e2e Loki config is not touched. |
| `pr_smoke.py` | The per-PR run: select, stack, seed, build base and PR, measure, re-measure what looks slower, render the comment. |
| `comment.py` | Renders the PR comment and decides the `perf-smoke` check. |
| `cold.py` | The warm-up before a build's first measured request and the cold re-measure of a flagged row (below, "Cold cells that one sample cannot fail"). |
| `daily.py` | The weekly run: last release vs `main` vs Loki, every set and range up to 24h. |
| `test/perf/cmd/perfhistory` | The Go program that keeps the history (`test/perf/history`), which `daily.py` and the weekly workflow call (`go run`): `weekly-write` appends the weekly run's lines to `history/<set>.jsonl` (`history/<set>.loki-defaults.jsonl` for the second profile) and renders `history/trend.md`, `acceptance.json` and the alerts; `weekly-plan` says what one full weekly measurement is; `last-commit` names the commit the newest one measured; `smoke-plan`, `smoke-write` and `smoke-judge` plan, judge and record the daily perf smoke (`test/perf/history`). |
| `results/` | Saved summaries, `<date>-<label>.json` from pull requests and `daily-<set>.json` (`daily-<set>.loki-defaults.json` for the second profile) from the weekly run. Commit these; keep raw rows out of the repository. |
| `history/` | Written by the weekly run only: append-only JSONL per set and the generated trend report. |

## Registry

Every shape declares the conformance registry items it measures in `covers`
(cases, behaviours, translations, LogQL constructs, endpoints).
`conformance/scripts/perf_evidence.py` joins the latest saved result for each
shape and range with those items and writes
`conformance/registry/generated/perf-evidence.json` and
[`conformance/reports/performance.md`](../../conformance/reports/performance.md),
which lists every item the proxy answers slower than Loki on first load; the
same items appear in `conformance/reports/gaps.md`. The conformance gate fails
when a shape covers an id the registry does not have, a shape covers nothing, a
saved result names a set or shape `shapes.json` does not define, or the
generated report is stale. Each measurement also records whether the proxy was
slower than Loki warm (and, when a run measured it, on refresh), next to the
cold flag; a row Loki's own cache counters (or the stale-answer check) say it
answered from its results cache is excluded from all of them. Fields an older
result never recorded (Loki's cache counters, refresh timings) are absent in the evidence: unknown, never false. After saving a result, run
`python3 conformance/scripts/perf_evidence.py` and `python3 conformance/scripts/gaps.py`.

## Process costs in PR smoke

The PR comment compares VL work for each pair of proxy processes, including
background reads. In `meta.json`, each `inventory_cost` entry covers one shard
and Loki profile. Its `total` runs from just before warm-up through the final
bounded log quiet check. It includes confirmations and cache flushes. A false
`quiet` means work could still be running. Startup before the first scrape and
later scheduled work are outside the window.

For each set, `prior` covers the time from the initial scrape to that set.
`first_pass` covers its matrix and refresh before confirmation. Compare the
two builds' prior warm outcomes before attributing extra calls to a code change.
A completed warm pass does not prove a specific cache hit. Check the proxy logs
for scanned and cached buckets. Compare flushed samples separately.

- `selects` counts completed upstream VL requests under `/select/`, including
  failures. `vl_bytes` counts decoded backend body bytes across all routes.
- `warmed`, `deferred`, `error` and `canceled` count completed inventory warm
  attempts by outcome. A deferral alone does not identify which limit applied.
- A failed scrape, missing upstream or byte counters, or a detected reset
  leaves the interval unknown. Totals include only pairs with both readings.
  Request headers have different boundaries. Subtracting them from process
  counters would give an unreliable estimate of background work.

## Step reuse in PR smoke

The PR smoke probes support for `-debug-vl-calls-header` on each build and runs
`perf_matrix.py --step-matrix` on its normal traffic. There are no additional
data requests. Each shard and the merged artifact contain `step-matrix.json`.
Filter by set, shape, range, registry IDs (`covers`), profile, target, phase
(matrix, refresh or confirm), run and end time. The first run of each pass
is run 0. First-pass and confirmation rows stay separate. Confirmation includes
every remeasured range of a selected shape, even when the timing verdict
for that range still uses the first pass.

- `planner` is the observed query plan lowering setting. `route` names the
  observed step evaluator. A build with lowering on can still delegate.
  The aligned profile controls step alignment independently.
- `eligible` indicates that the lookup ran or was explicitly bypassed.
  `lookup` records hit, partial, miss, fallback or error. `bypass`,
  `fallback` and `admission` report reasons available by response start.
  A miss does not establish that the asynchronous store succeeded.
- `vl_calls` counts calls started by this request before headers, which
  can exclude later streaming calls. `response_cache` reports the separate
  whole-answer cache. Absent observations are null, including on older builds.
- `status`, `loki_status`, `code_match` and `error_body_match` compare
  matching windows, using a digest of the entire error body, including a
  zero-byte HTTP error. The latter is
  independent of documented error variations. `signature_match` compares
  the timing run's compact signatures. Only `oracle_parity` carries a
  completed original-window differential verdict. `reference_skip` records
  unusable timing references. Missing evidence stays null.

To measure both modes, run the same `pr_smoke.py` selection in separate
output directories with `--query-plan-lowering on` and
`--query-plan-lowering off`. Each option sets both builds and requires
both to support the flag. CI uses each build's stack setting by default.
The comment counts only observed requests. It never credits a missing mode.

## Running

On the e2e compose stack, run the baseline build and the candidate build as
local binaries next to the stack (the stack itself is not restarted):

```bash
# each build: its own port AND its own admin port, the stack proxy's flags,
# the stack's VictoriaLogs, and no rate limit (the stack proxy has none)
./proxy-main   -listen=127.0.0.1:13190 -admin-listen=127.0.0.1:13191 -backend=http://127.0.0.1:19428 \
               -rate-limit-per-second=0 -rate-limit-burst=0 <flags from `docker inspect e2e-proxy-underscore`> &
./proxy-branch -listen=127.0.0.1:13192 -admin-listen=127.0.0.1:13193 -backend=http://127.0.0.1:19428 \
               -rate-limit-per-second=0 -rate-limit-burst=0 <same flags> &

# prove each port belongs to the process you started: a stale proxy on the
# port keeps answering when a new one fails to bind, and measures the wrong build
[ "$(lsof -nP -iTCP:13192 -sTCP:LISTEN -t)" = "$BRANCH_PID" ] || echo "port 13192 is not ours"

python3 bench/ab/perf_matrix.py --set control --runs 5 \
  --target main=http://127.0.0.1:13190 --target branch=http://127.0.0.1:13192 \
  --target loki=http://127.0.0.1:13101 --long-runs main=1 --out /tmp/control.raw.json

go run ./test/perf/cmd/perfreport summarize /tmp/control.raw.json \
  --baseline main --candidate branch --label pr123-control --save bench/ab/results/
```

`summarize` prints the table for the pull request description:

```
| shape | range | main | branch | loki | change | result vs loki |
| B grouped sum, filter, no drop | 3h | **502** | 0.13s | 0.01s | fixed | same series, sum ±0.06% |
| B grouped sum, filter, no drop | 1h | 3.64s | 0.04s | 0.00s | 88.85× | same series, sum ±0.17% |
...
Verdict: 36 shape×range — 15 fixed, 8 faster, 13 same; results: 0 new difference(s) from loki, 2 pre-existing (also on main).
```

To see what moved between two saved runs (a release against the previous one,
or a pull request against the last result for the same set):

```bash
go run ./test/perf/cmd/perfreport compare bench/ab/results/2026-09-23-pr611-control.json \
  bench/ab/results/<new>.json --target branch
```

It lists only the shapes that changed beyond noise and prints one summary line.

### What a cold, warm and refresh number mean

Every number is what a client sees, so the cold time must be computed, not
answered from a cache the harness itself filled.

| timing | windows | Loki | proxy builds |
|---|---|---|---|
| cold | run 0 of a shape x range, on a window no earlier request of that query covered | no header; whether its results cache answered is read from its own counters | no header |
| warm | runs 1.. , each window shifted back by the shape's `shift` (a minute by default) | no header; its cache serves the overlapping splits, as for a user | no header |
| refresh (opt-in) | run k ends at `end + k*refresh_s`, the last run at `end` (nothing in the future); the p50 of runs 1.. | no header, so run 0 fills its cache the way a first dashboard load does | no header |

### Cold cells that one sample cannot fail

A cold cell is one sample per build: run 0, taken right after the other build's request. The
builds do background work after a request (window warming, label refreshes) and VictoriaLogs may be
busy with it, so one sample can be slow on a build that is not: two PRs failed `perf-smoke` on
`A explore volume, 2 filters, drop` and on `X1 json filter level_extracted, by level` (1h, cold) while the
base and the PR made the same upstream calls and every other run of the row was equal. The confirm
pass cannot clear that. Its windows share the first pass's 1-hour split buckets, so the proxies answer its
run 0 from their window cache (0.02 s against 3.8 s); it is a warm re-measure, and it only keeps the
first pass's cold columns when Loki's cache answered.

`pr_smoke.py` therefore does three things, and changes no threshold, lock or rule:

- **Quiet before a cold request, and the builds take turns** (`perf_matrix.py --quiet-log`, `--quiet-cap-s`,
  `pr_smoke.py --quiet-cap-s`, default 4 s, 0 = off). This is the source of the interference: the build asked
  first leaves background work (window warming, `stream_field_names` calls) running while the second one is
  measured. Before run 0 of every shape x range, a build's request waits until the *other* build's log has not
  grown for 1 s (every upstream request is logged), at most 4 s; Loki is not waited for and does not wait. The two
  builds also swap places on every other shape x range and on every other run within one (base, PR on the first
  run of the first, PR, base on its next run and on the first run of the next; Loki always last), so no build is
  systematically second and no build keeps the shorter gap between its own requests for a whole shape x range. Warm runs are not delayed. The seconds spent are in each raw file
  and in `meta.json` as `quiet_wait_s`. The two re-measures below are the safety net for what this does not remove.
- **Warm-up** (`cold.warm_up`, `--warm-rounds`, default 3 at most). After a build starts and before its
  first measured request: labels, label values, a metric query and a log query on a window below every
  block of every set (none of them has a measured shape's URL or window), repeated until a round is
  not slower than the one before it beyond the noise, then until the build's log has been quiet for
  2 s (10 s at most). It removes the start-up state from the first cold cell of every set. It does not
  by itself remove the interference above.
- **Cold re-measure** (`cold.recold`, `--cold-samples`, default 3; 0 keeps today's single sample). Before the
  confirm pass the first-pass summary is judged by `over2x.gate` as it always was (baseline, locks,
  bounds, the other profile's base). Each shape x range with a new or worsened **cold** finding then
  gets 3 more cold samples of each build, on windows below every block (1 minute apart): the build's
  caches are flushed (`/admin/cache/flush`, the main listener with the stack's admin token), both builds'
  logs go quiet (2 s without a line, waited for in parallel, 10 s at most), and the request is sent; the build asked first alternates (base, PR, PR, base, base,
  PR). The cell of both builds becomes the **median of the first-pass sample and the 3 new ones** (`ᵐ`
  in the cold table, the samples under `cold_samples` in `summary-<set>-<profile>.json`), and the gate
  judges the row exactly as before. Loki's cold is not re-measured (its cache would answer).

**Cold against the base build.** Some cold runs are never compared with Loki: the label browser's `/labels`
answers the same names for every moved window, so its rows are marked stale (as if Loki's cache had
answered) and no ratio judges them. A shape that carries `"cold_vs_base": true` in `shapes.json` holds its cold
to the base build's instead (`over2x.cold_vs_base`): the PR build's cold may not be slower than the base
build's beyond the gate's noise (30% and 100 ms, the warm verdict's). Such a row is re-measured like a cold
finding (3 flushed samples of each build, the median of four) and then fails `perf-smoke`, listed under
"Cold slower than the base build" in the comment and as `cold_vs_base` in `verdict.json`. The label browser
shapes carry it; their cold against Loki is the open target `semantics/label-browser-cold-first-listing`.

What that keeps. A real cold regression is slower in every sample: the median stays slow and the
row stays a finding (`worsened` for a row already above 2× on the base or listed, `new` otherwise,
locked rows judged at their bound). One slow sample among four never enters the median (it is the
mean of the second and third); two of four put it half-way between the fast and the slow value, where
the unchanged noise rule decides; three or four slow samples fail the row. When a sample cannot be taken (flush refused, an error status, a shape on a
moved window `end_offset`) or the run's re-measure budget is used up (`--cold-budget-s`, default 300 s, in
`meta.json` as `cold_resample_s` and per row under `cold_resampled`), the row gets the **first pass's cold back for
every target** and its finding stands: the confirm pass had replaced the proxies' colds by window-cache
answers, and keeping them would clear a finding on a measurement that was never cold. Only rows the gate already calls a
cold finding are re-measured, so a clean PR pays for the warm-up (a few requests and one quiet wait per build and profile) and
nothing else; a flagged row costs 6 requests of its own time plus one quiet wait (parallel over the builds) before each of the 6, in the proxy logs of the failed runs a 2 s gap without a line starts 4 s (median) to 12 s (90th percentile) after a request, so a flagged row takes about a minute and the budget holds about five.

Measured on the 74 first-pass cold cells of 1 s or more in 12 recent `perf-smoke` runs (base and PR, both
profiles), the PR ÷ base ratio has a median of 0.99 and exceeded 1.3 once; the two failures above were
1.63 and 1.41. The cells are stable and the tail is rare, which is why the gate stays on a cold cell and
asks for more samples only when it is about to fail one.

A strictly cold comparison, where neither side answers run 0 from an extent
another set or range filled: start the stack with `--loki-uncached` (`stack.py`
and `pr_smoke.py`; it adds `docker-compose.ab-loki-uncached.yml`, the stack's
Loki with every query results cache off through Loki's
`-querier.cache-*-results=false` flags) and pass each proxy's
`/admin/cache/flush` to `perf_matrix.py --flush-before-run0`. Loki then computes
every request, so in such a run its warm and refresh numbers are cold numbers
too: use it for the cold column and a normal run for warm and refresh.

- No target gets a `Cache-Control` header. Loki 3.7.7 does not honour
  `Cache-Control: no-cache` on `query_range` or index `volume_range`: it still
  looks up and stores results-cache entries with it (the query frontend decodes the
  request without caching options), so sending it would only claim a bypass that
  does not happen. Instant metric queries have no results cache and log queries
  never use it. Loki's own counters are the ground truth for whether a cache
  answered (below).
- Sets do not share windows. `pr_smoke.py` gives each selected set its own block
  of windows (`perf_matrix.plan_windows`): the first pass, the confirm pass (which
  uses the set's real `shift`, not a minute) and the refresh pass (on top: the one that models a
  refresh at now), stacked downwards
  from the first set's end, each block as long as the set's largest `shift` needs.
  No request is sent twice across sets, so a later set (the control set after a
  change set, say) never meets an exact-URL cache an earlier one filled. The seeded window
  grows with the number of sets to hold the blocks; `meta.json` records the plan
  (`windows`, `seed_s`, `end`). Shapes of one set may still share a URL on purpose
  (a refresh twin of a plain shape). `--end` pins the first set's end, so a run is
  reproducible window for window.
- Blocks are disjoint in `end`, not in data: a 1h window overlaps the data of the
  neighbouring block's 1h windows. The proxy's window cache and Loki's split cache
  can reuse overlapping data on warm runs; that is what a user refreshing a panel
  gets. Loki's results cache also reuses overlapping time extents of the same query
  string, so a query an earlier set already ran is answered by Loki's cache from
  those extents even on another block of windows. Loki's counters detect it (below),
  and `pr_smoke.py` then takes the first set's computed Loki cold for that query as
  the later row's reference (`loki_cold_reused_from`: the first set and shape; the
  row's other fields are unchanged), shown with `↺` in the cold table. Only a later
  row whose Loki cold was cache-served is changed, and only when the first
  occurrence was a 200 Loki computed. Across `shapes.json` this applies to the
  control set's `json volume no filters` (also `D volume, no filters` of
  `json-filter-pushdown`), to
  `sum(count_over_time({service_name="nginx-ingress"} |> "<_> \"GET <_>" [1m]))`
  (`pattern-line-filter` and `pattern-line-filter-anchoring`) and to the metadata
  endpoints the `metadata-inventory` and `metadata-freshness` sets share.
- Loki's own counters (`data.stats.cache.result`, and the other `*Result` sub-caches
  `volumeResult`, `seriesResult`, `labelResult`, `instantMetricResult`) are stored on
  every Loki request as `cache` (entriesFound, entriesRequested, bytesReceived). A cold
  run with entriesFound or bytesReceived above zero in any of them is marked
  `cold_cache_served` and shown with a dagger in the cold table: Loki's cache answered
  it. `statsResult` is the index-stats cache Loki uses to plan a query; it is hit on
  almost every request, is not a cached answer and is ignored. That adds to the older
  check (identical answers for windows a minute apart, the `†` after a warm number).
  Warm runs finding entries is expected and does not mark the row.
- Refresh is a tracking figure: it is shown next to cold and warm and recorded in
  the evidence (`slower_than_loki_refresh`); it never changes the check's verdict.
- The evidence flags `slower_than_loki_warm` and `slower_than_loki_refresh` are recorded
  only for rows of a run that gave each set its own windows (`isolated_windows`):
  older results shared windows between sets, so their Loki warm figures may come
  from a cache an earlier set primed. For those rows the flags are absent
  (unknown) while the recorded warm p50s still show.

The stack's Loki is not Loki's default Loki: see the next section.

### Like for like: the two Loki profiles

`test/e2e-compat/loki-local-config.yaml` sets `query_range.align_queries_with_step: true` and
`limits_config.max_cache_freshness_per_query: 0s`; Loki's own defaults are off and 10m
(`-querier.align-querier-with-step` and `-frontend.max-cache-freshness`, Loki's configuration reference,
https://grafana.com/docs/loki/latest/configure/, Loki v3.7.9). A Loki with
the first setting moves both bounds of a metric `query_range` request down to a multiple of
the step (`internal/proxy/testdata/step_align_loki_answers.jsonl.gz` records Loki's answers) and, with the second, caches results up to the
present, so it answers a refresh that moves less than a step as an exact results-cache hit (3-5
ms). A proxy build compared with that Loki must do the same work the same way, so every pass is
made against one of two profiles (`stack.PROFILES`) and every row, comment line, gate finding and
evidence record names its profile:

| profile | Loki | proxy builds |
|---|---|---|
| `aligned` | the stack as it is: align on, freshness 0s | `-align-queries-with-step=true` |
| `loki-defaults` | `docker-compose.ab-loki-defaults.yml`: `-querier.align-querier-with-step=false -frontend.max-cache-freshness=10m` (flags win over the config file, as in `docker-compose.ab-loki-uncached.yml`) | their defaults: the flag is removed from the build's own stack flags, and a build whose `-align-queries-with-step` defaults to on (`stack.source_align_default`, read from the build's `cmd/proxy/main.go`) runs aligned, recorded as `proxy_align: on`. That is like for like: a Loki with its defaults floors the start to the step too, in its metric splitter (`split_queries_by_interval`, 1h by default, per Loki's configuration reference), and rounds the end up where the aligned proxy moves it down |

- One seeded stack serves both, each on a Loki process of its own ("What the reference Loki
  holds" below): after the first profile `stack.set_profile` recreates only
  Loki (its results cache is in memory, so the second Loki starts cold) on the same volume,
  checks `/config` shows the profile's two values and waits until Loki and VictoriaLogs count
  the same lines again. Every build is restarted per profile with its own work directory and log.
  Each profile has its own block of windows, so no request is sent twice across profiles either.
- A build without `-align-queries-with-step` (an unknown flag exits the process) is found by
  `stack.probe_align_support` on the built binary (`proxy -align-queries-with-step=true -help`
  stops at the flag for a build without it, at `-help` for one with it; anything else counts as
  unsupported). In the `aligned` profile it runs without the flag, `meta.json` and the comment say
  so (`profiles.aligned.proxy_align`, `not_like_for_like`), and its rows are marked `‡`: shown,
  never compared (no verdict against the base build, no PR ÷ Loki, no gate, no history ratchet,
  no above-2× row, no evidence of "slower than Loki"). The planning (windows, seed) reads
  `cmd/proxy/main.go` at the refs; the probe on the binary decides what runs.
- `--profiles auto` (the default) runs `loki-defaults` for the whole selection and `aligned`
  for its range-metric shapes only (log, instant and metadata queries keep the bounds the client
  sent, so the flag cannot change them) and only when a build supports the flag; `both` runs
  the whole selection in both, `aligned` or `loki-defaults` one. When no build supports the flag
  the comment says the `aligned` profile did not run and why.
- A row is above 2× Loki when it is above 2× in either profile; the comment, the annotation
  and `verdict.json` give both PR ÷ Loki ratios (`not run` for a profile that did not run).
  A locked row (registry `perf:` block) is judged against its bound in each profile.
- Cold: a Loki cold enters a ratio only when Loki computed it. A cache-served cold (`†`) is
  printed with the mark and is in no ratio; the confirm pass re-measures the warm numbers and
  keeps the first pass's cold columns, with their marks, whenever its own Loki cold was
  cache-served (`cold_from_first_pass`, `¹`): Loki's results cache reuses overlapping extents of
  a query, so a re-run on fresh windows over the same data is cache-served almost always.
  The confirm pass's own cold is a warm time for the proxies (window cache); a row whose first-pass
  cold is a finding gets its cold re-measured instead (`ᵐ`, "Cold cells that one sample cannot fail").
- Files: `raw-<set>-<profile>.json`, `summary-<set>-<profile>.json`, `proxy-<build>-<profile>.log`;
  the weekly run writes `results/daily-<set>.json` (aligned, as before) and
  `results/daily-<set>.loki-defaults.json`, `history/<set>.jsonl` and `history/<set>.loki-defaults.jsonl`.
  A summary or history line with no profile was written before the profiles existed: aligned, with an
  unaligned proxy side. `conformance` evidence takes the latest summary per row and prefers
  `loki-defaults` of the same date.
- Freshness only bites on windows near now. Loki caches every part of a window older than
  `max_cache_freshness_per_query` and recomputes the newest part, so a window that ended half
  an hour before the request is a cache hit in `loki-defaults` too, as in `aligned` (the first
  validation run, with every window in the past, showed Loki's refresh at 3-5 ms in both profiles).
  So the windows are placed to be near now when they are requested, never after it (a window that
  ends in the future makes Loki compute more than a dashboard would): the end is the time the seed
  starts, the first block of the first profile is requested about a minute after, the refresh pass
  is the top of its block (`perf_matrix.plan_windows`) and the first pass follows it by a few
  minutes. `meta.json` records, per profile, the youngest and oldest age of a requested window
  (`profiles.<p>.window_age_s`: seconds from the window's end to the request; the raw rows carry the
  request time as `at`). Limits: a block is 15-20 minutes tall and is traversed in two or three, so
  the lower blocks of a large selection are older than the horizon when they run (they then measure
  what both profiles share), and the weekly run keeps one `end` for all sets. Read a `loki-defaults`
  Loki number next to the age of its window, not as a property of the profile alone.
- The profiles run in the order `loki-defaults`, `aligned`; their blocks of windows are planned in
  that order. Both run on a new Loki process that reads the seed from storage. The lines of the
  profile that ran second carry `loki_restarted`, and the ratchet takes neither entries nor
  losses from them. Compare a proxy with the Loki of its own profile, not the profiles with each other.
- What the reference Loki holds: every seeded line once, in storage, and none in memory. When the
  seed is in, the harness waits until Loki has no chunk in memory and no flush queued, and starts a new
  Loki process (`stack.Stack.fresh_loki`). Before each profile it asks Loki to count the seed and reads
  the statistics of that answer (`test/registry/cmd/lokireads`): a line read twice, or other lines
  processed than counted, stops the run with the reason. The A/B Loki has no write-ahead log
  (`-ingester.wal-enabled=false`): with it, a new process replayed the seed into memory beside the copy
  in storage, read each line twice and needed far more memory. Until 2026-12-28 this was
  the `aligned` Loki of a run with a short seed, and `loki-defaults` ran on the seed's own process, which
  held part of the seed twice.
- Recent data: a deployed Loki keeps its newest rows in memory and the older ones in storage. The A/B
  measures the storage part only. The process that took the seed is no better model of the memory
  part: it has hours of rows and a flush backlog from one backfill. So a figure here says nothing
  about how fast a deployed Loki answers for rows it has not flushed yet.
- The mark in the history: a line measured on this reference has `"loki_reference": "stored-once"`,
  as has its day in `acceptance.json`. The alerts compare a line only with earlier lines of the same
  reference, so the first run after the change is compared with nothing.
- CI cost (local figures: a laptop with a warm Go build cache, the control smoke subset of 8 shapes plus
  `unwrap-conversion-error`, 1h, 4 runs, no refresh; a hosted runner is slower in the build and the seed,
  which this change does not touch):

  | run | what | total | Loki recreate | matrix |
  |---|---|---|---|---|
  | before | one profile, the stack's Loki (`--profiles aligned`) | 88 s | none | 26 s |
  | after, no build with the flag (today) | `loki-defaults` only (`--profiles auto`) | 95 s | none | 35 s |
  | after, a build with the flag | `loki-defaults` + `aligned` range-metric subset | 190 s | 44 s | 35 + 23 s |

  Until a build supports `-align-queries-with-step`, `auto` runs the single `loki-defaults` pass in place of the
  `aligned` one (its matrix is longer here because Loki recomputes what its freshness horizon keeps out of its
  cache). Once a build supports it, a pull request adds the Loki recreate (about 45 s with the count
  check), a few seconds of proxy starts and the matrix of the range-metric subset of its selection:
  about 70 s on the 8 + 9 shapes above (the 190 s also holds the build of the older branch used as the
  flag-supporting build, 41 s against 14-19 s) and, on the 17-minute runs of the larger selections, about
  10-20% (not measured on a hosted runner). The seed does not grow. The weekly run runs the same two passes
  with every shape in `loki-defaults` and the range-metric shapes in `aligned`; it skips `aligned` until a
  build supports the flag. Its duration was not available when this was written: compare the first
  two-profile run with the workflow's `timeout-minutes: 240` before relying on it.
- `--loki-uncached` replaces Loki's whole command and cannot be combined with the `loki-defaults`
  profile or with moving the stack between profiles.

### Rows with no stored level

The generator puts a `level` stream label on every row, so a run answers
`detected_level` from the stored fields. To measure the routes that read the
level from the line (JSON `level`, logfmt, plain text), seed a stack whose
rows have no stored level and run the same sets on it:

```bash
python3 bench/ab/pr_smoke.py --base origin/main --no-level-label --out /tmp/ab-body-only
```

(`stack.py seed --no-level-label` does the same for a hand-run stack; the
generator option is `LOG_NO_LEVEL_LABEL=1`.)

The level-filter sets follow the two seeds. `level-filter` (detected_level
filters, Drilldown's level pill and volumes, level filters after a parser,
metrics by detected_level, keep and drop of the level labels) answers with data
on both seeds, so run it on each; its unknown forms (`=~"unknown|error"`) put the
rows without a level under data on the line-only seed. `level-filter-stored` (the
`level` stream label and `level_extracted` filters) answers with data only on the
default seed and is empty on the other (Loki too). The per-PR smoke and the daily
run seed the default stack only, and an empty answer on both sides compares as
the same, so a set that is only meaningful on the line-only seed is not added to
`shapes.json` (`detected_level="unknown"` alone is such a query). Any change to the
code that derives, filters or exposes the level selects these sets through the
registry like any other.

### The first view of a window

A proxy remembers what it learned about a window (which level fields and keys it
holds, that no line needs the slower path), so a warm run does not measure the
first request after a restart, which is what a dashboard opened after a deploy or
a new time range costs. `cold_first_view.py` measures it: a stack seeded with rows
that have no stored level (the data the detected_level pipes read), VictoriaLogs
capped at 2 CPUs, and every build started fresh before each request.
`cold_first_view.py cold --build before=054d1706 --build main=d12a062c --build
head=HEAD --runs 1h=7,24h=5 --out <dir>` writes `coldrestart.json`: wall time and
VictoriaLogs' cgroup CPU (Docker's container stats) of every sample, the builds
interleaved round by round, and the medians; `probes` mode writes `probes.json`:
the requests one first view sends to VictoriaLogs and what each costs when replayed.
The results of a run are committed as `results/oneoff/<date>-<name>-coldrestart.json`
and `-probes.json`.

## Reading the results

- Timings are warm p50 over the runs after the first; the first run is kept as
  `cold` in the summary JSON. A shape is `faster` or `slower` only when the p50
  moves by more than 25% and 50 ms (`--noise`, `--min-delta`).
- `fixed` and `broken` compare HTTP status: the baseline failed and the
  candidate answers, or the other way round. A row is also `fixed` when the
  baseline answers 200 with an answer that differs from Loki's and the
  candidate's equals Loki's: a wrong answer has no timing to compare with. The
  2× Loki bounds (cold, warm, moved) still hold the candidate on such a row.
- `result vs loki` compares each run's answer with Loki's for the same window.
  Differences the baseline also had are counted as pre-existing, not as new.
  Near the live edge Loki can answer from its results cache or lag on the
  newest samples, so small sum differences at 1h are expected; the series set
  must match.
- Warm timings compare cache-assisted answers on both sides: Loki's frontend
  splits a range into 1h pieces and caches each one, so moving the window by a
  minute recomputes only the newest piece; the proxy has its own window cache.
  Use `summarize --cold` for first-run timings, which is what a user opening a
  new panel sees (see
  [What a cold, warm and refresh number mean](#what-a-cold-warm-and-refresh-number-mean)). A cell marked `†` returned identical answers for windows a
  minute apart — a cache or a stale view answered, not a like-for-like timing.
- The VictoriaLogs container's restart count is recorded before and after. A
  run that spans a restart is marked `INVALID` and must be repeated; never
  attribute its errors to either build.
- The Loki container's restart count is read when a profile's Loki is ready and
  after each set (`pr_smoke.check_loki_survived`). Loki 3.7.10 can exit on its
  own with a nil-pointer panic in the pattern ingester's push tee
  (grafana/loki#23075) and Docker restarts it; a pass that spans that restart
  stops the run as not completed, with `measure-<profile>-backends.json` and
  both backends' log tails. A seed during which Loki exited, or whose push Loki
  answered with its push deadline (a 5xx naming `DeadlineExceeded`, seen while
  the ingester flushed a seed checkpoint; the generator exits with
  `LOKI_PUSH_DEADLINE_EXIT`, 75), is done again on a
  fresh stack (`down -v`, `up`), at most `SEED_ATTEMPTS` (3) times
  (`stack.Stack.seed_fresh`; `meta.json` `seed_attempts`, evidence per attempt
  in `seed-<profile>[-attemptN]-*`): nothing is pushed twice to a stack, so
  Loki and VictoriaLogs never hold different copies of a line; a seed that
  finished on a Loki that restarted is done again too: without a write-ahead log
  the lines it held in memory may be lost. A Loki moved to a profile
  (`set_profile`) that exits on its own is recreated on the same data, at most
  `PROFILE_ATTEMPTS` (3) times (`profile-<profile>-attemptN-*`). Any other
  failure, a Loki killed for memory (no `panic:` line in its log) included,
  ends the run at once. Every profile pass
  leaves `profile-<profile>-backends.json` and the log tails, also when it
  went well, so an empty or slow Loki answer can be read against Loki's log.
- `loki-deaths.json` (every run, the weekly ones included) lists each Loki
  process that ended without being asked to: when, its exit code and whether it
  was killed for memory. It comes from Docker's events, recorded from the
  stack's start (`stack.Stack.watch_loki`, read by
  `test/registry/cmd/containerdeaths`). The `state` in a `*-backends.json` is
  the container's state now: after a restart its `exit_code` 0 and
  `oom_killed` false describe the new process, so read `process_deaths` beside
  it. `"recorded": false` means the recording ended early or never started, and
  an empty list then proves nothing. A memory kill by the whole machine, not by
  the container's limit, shows as exit 137 without the memory flag.
- The A/B Loki runs with `stack.LOKI_AB_FLAGS` on top of the stack's command
  (in the project's generated overlay; the shared e2e config is unchanged):
  gRPC messages between its querier and frontend may reach 128 MiB (a sharded
  inner result of B2 at 1h is 93 MB, and a full hour split of B2 at 6h, step
  10 s, is 68 MB; at 64 MiB those requests timed out at 180 s instead of
  answering in seconds). Only `pr_smoke.py` writes that overlay;
  the weekly `daily.py` run does not.
- Both profiles in the generated history overlay set the ingester store
  lookback to the age of the oldest fixture plus the measurement margin,
  rounded up to whole days. This keeps the moving store boundary outside
  the query windows. The harness checks the effective value on Loki's
  `/config` before measuring each profile. Missing or different values fail
  the run. The overlay leaves step alignment, cache freshness and query
  ranges unchanged. Loki timings across different lookback settings can
  reflect different backend work. Compare the two builds in the same run.
- A stitched Loki reference (Loki could not answer the whole request) reads
  each piece in its own correctness spelling: pieces of one split interval
  under a shared spelling would be answered from the results-cache entry the
  first of them stored, and the stitch would rightly fail as not computed.
- A Loki `query_range` read answered 200 after at least Loki's query timeout
  (`--loki-query-timeout`, default 60 s, 0 turns it off) is an unavailable
  reference, handled as a read that timed out: Loki cancels the querier work
  that missed its deadline and still answers 200, with holes and wrong sums
  (a 79.0 s read of the F1 row answered 19,678 of 64,815 points), so its
  reference is stitched from pieces. The decision is the Go command
  `test/registry/cmd/refvalid` (`perf_matrix.mark_incomplete_reference` is its
  adapter, asked only for a 200 of at least the timeout); the row keeps the
  read's status, seconds and size and says `reference_incomplete`.
- A Loki reference lower than every build at the same points (a point Loki
  leaves out counts as 0), where the builds differ from it in values or points
  only, is read once more with a fresh spelling
  (`perf_matrix.lower_reference_reread`): the row keeps
  `lower_reference_reread` with those points (up to 50), Loki's second answer
  at them, whether it now equals the builds, and Loki's own statistics of both
  reads (`data.stats` without the cache block). The read is not one of the
  row's `extra_reads`. For a shape without `reference_reread` the verdict is
  the first reference's, unless Loki's own statistics prove that read
  incomplete (`bench/ab/gate.ReadAgainReplaces`, asked through
  `over2x.gate_op`; the row keeps its answer as `replaces_first_read`): the
  first read processed fewer lines (`totalLinesProcessed`) than the second,
  the second is a complete 200 of other bytes, it equals both builds at every
  point where the first was lower and leaves no point lower. The builds are
  then held to the second read in a full comparison, as for a
  `reference_reread` shape (`reference_unstable` carries both digests); any
  condition missing keeps the first read's verdict and the row red.
  A shape with `"reference_reread": true` (the unwrap-gate set) is read again
  whenever the builds differ from Loki in values or points only, and judged on
  both reads: a build equal to the second read gets `same` (its first-read
  facets stay in `facets_vs_first_read`, `reference_read` is `reread`) and the
  proof carries `reference_unstable` with both digests; a build equal to
  neither read, a second read equal to the first, or a failed second read
  keeps the first-read verdict, so a Loki that never settles on the builds'
  answer leaves the row flagged. (`perf_matrix.reread_verdict`)
- Loki answers `detected_labels` for a window in its newest hours from its
  ingesters only, and the seed's final `/flush` (`chunk_retain_period: 0s`)
  empties them: after it, `drilldown detected labels` 1h got `{}` from Loki
  and had no Loki answer to compare. The 6h and 24h requests also returned
  empty objects after the flush in run 50340741379. The shape’s
  `pre_flush_loki_ranges` declaration (1h, 6h and 24h) sends its Loki requests at those ranges once every line
  is in and before the flush, while the ingesters hold the window as a live
  Loki's do: every matrix, confirm and refresh window of the seeding profile
  (`pr_smoke.pre_flush_loki_requests`, `Stack.before_flush`,
  `pre-flush-loki.json`). The matrix answers those Loki requests from the
  recorded replies (row `loki_source: "pre-flush"`, Loki's timing is the
  recorded one) only for the same URL and headers and a nonempty 200 answer; any other
  request is sent to Loki as before. The builds are measured as always and
  compared with that answer. Loki can list streams outside the requested
  window. The independent seed check requires a positive production count
  in every full ten-minute slice as well as equality between backends.
  This check reuses the existing counts. It cannot prove the cardinality
  of an individual label, which still needs its own comparison.
- Repeated 24h raw-row scans can exhaust the shared VictoriaLogs. When a
  baseline still takes a raw-row path, cap its long ranges with `--long-runs`.

## Automation

### Product pull requests: the A/B smoke

`.github/workflows/perf-ab.yaml` (check `perf-smoke`) runs
`pr_smoke.py` on each push to an eligible product pull request:

1. The shared scope gate skips the job for docs, CI, tests, chart, registry or
   harness-only changes. On product PRs, `selection.py` maps the changed files
   to shapes (below).
   - **Shards.** `perf-plan` selects the shapes and calls `pr_smoke.py --split`
     with a ceiling of twelve when `runtime_proof.required` is true, otherwise
     four. Large required selections can use up to twelve shards of about equal cost:
     one pass per shape in loki-defaults, plus one per range-metric shape in
     aligned. Each set goes to exactly one shard, most costly first, to the
     least loaded shard. A selection that costs less than `SHARD_MIN_COST`
     (40) per shard stays one shard, because each additional shard costs its own
     stack and seed. More shards reduce per-runner query work; they do not remove
     long-history seed requirements or establish that a run fits its time budget.
     A set is never split, and its cost is its cells times an optional `cost_factor`
     in `shapes.json` (default 1; the unit is about 20 seconds). `series-level-fine-step`
     (10) and `mixed-parser-metrics` (9) carry the factor their measured cells need, so
     a shard of four of them no longer runs an hour next to shards of 90 ordinary cells.
     A shape can carry its own `cost_factor` too, multiplying its cells only: B2 of
     `aggregation-over-binary` (14) waits out Loki's 180 s timeout and a stitched answer
     at 6h and 24h, so it gets a shard of its own instead of pushing a shard of 25
     ordinary shapes past the job limit.
     A cell's history is its range plus its shape's `end_offset`, so a set that asks
     24h ending two days ago (`metadata-freshness`, a 72-hour seed) counts as a
     long-history set and gets the long-seed shards.
     A shard seeds the history its longest range needs: about 6 minutes for the 26 hours of
     the 24h ranges, about 40 for the 50 hours of a 7d range. Sets with a range over 24h
     therefore share as few shards as keep their measuring in reach, and that seed counts in
     those shards' load; a shard's budget is 75 minutes (90 on a baseline).
   - Each `perf-smoke-shard` runs steps 2 to 5 below for its sets, on its own
     runner and fresh stack, so a shape's three targets always share one
     stack.
   - `perf-smoke` (the check) runs `pr_smoke.py --merge` over every planned
     shard's outputs and renders the one comment and verdict a single run
     would give. A shard that wrote no verdict, or did not complete, makes the
     run incomplete. A shard whose VictoriaLogs restarted makes it invalid.
   - Loki's cold reuse across sets (step 4) only applies within one Loki
     process, so each shard does it for its own sets.
2. A fresh Loki and VictoriaLogs start from the e2e compose file with
   `docker-compose.ab.yml` (own project, container names and ports). The base
   and PR binaries compile with bounded parallelism before ingestion. Then
   the log generator seeds the planned window into both (about 75 lines/s,
   seeded random, lines on half-second timestamps) and waits until both count
   the same lines in every 10-minute slice (the window is the longest range plus
   one block of windows per selected set, see above). After 10,000 successfully
   dual-written stream objects, the seeder triggers `/flush` at an existing
   payload boundary. This does not change rows, labels or timestamps, and is
   not a memory bound or proof that flushing has completed. A failed push or
   flush stops the seed without replay; the final flush and per-slice count
   checks still determine fixture readiness. Outside this seeder, the optional
   `LOG_BACKFILL_FLUSH_STREAMS` is disabled unless set to a positive integer.
3. Each build runs as a host process with its own tree's flags of the stack's
   `loki-vl-proxy-underscore` service. A port that is not free fails the run
   instead of measuring someone else's process.
4. `perf_matrix.py` runs the selected shapes over 1h (instant shapes at one
   instant), 4 runs each, base, PR and Loki interleaved per request on the
   same windows, each set in its own block ending at or below the seeded
   data's end. Matrix, confirmation and refresh anchors use a whole minute
   shared by the selected whole-second metric steps. The seed includes any
   extra gap between passes. A minute alone can cut a two-minute step in half.
   On such a request Loki defaults extend the end to the next step while
   aligned builds stop at the preceding one. Per-run shifts and explicit
   offsets still exercise off-grid requests. No target gets a `Cache-Control` header; a query
   an earlier set already ran takes that set's computed Loki cold.
   Required runtime cells retain complete first-pass bodies up to 32 MiB per
   target and 96 MiB per cell. After timed targets finish, a cached Loki
   answer can be supplemented by one computed correctness read at the exact
   original window, using an equivalent whitespace suffix. Full labels,
   timestamps, values and supported error replies are compared separately;
   this extra read never replaces Loki's measured timings or cache labels.
   Missing or oversized evidence remains incomplete, except for a shape that
   declares `bounded_compare` (below). Confirmation and refresh
   keep independent receipts for their own first windows.
   A query_range shape that declares `"bounded_compare": {"top_n": N, "order":
   "value-desc-labels-asc"}` in `shapes.json` (DL3, about 517,000 series and
   33.6 MB at 24h) keeps an answer above 32 MiB as its bounded summary: the
   series count, the point count, the sum of every value and its top N series
   with their points. A series' value is the sum of its points; the highest
   come first, and series of equal value in the order of their label sets
   (sorted name/value pairs). The proof then needs Loki's summary computed (its
   cache counters, or one correctness read), and each build's series count,
   point count, sum and top N equal to Loki's. A missing or truncated answer
   has no summary and stays incomplete. A smaller answer, or a shape that does
   not declare it, keeps the full comparison and the cap.
   A Loki metadata reference that answers no row (`{}`, or no labels, fields
   or values) while every build answered rows is asked once more, after
   `perf_matrix.EMPTY_REFERENCE_WAIT_S` (5 s), with the correctness spelling; the
   proof keeps the first answer and the wait as `empty_reference_retry`. An
   answer still empty leaves the proof incomplete; an answer empty on both
   sides is not asked again.
   Metadata APIs that genuinely omit cache statistics retain their complete
   measured API response as an observation with cache status unavailable,
   never as a computed cache miss. Present cache statistics remain validated;
   volume cache hits still require the separate computed reference. Existing
   narrowly documented registry deviations remain visible; any other candidate
   difference blocks, while a corrected candidate may differ from main.
5. A shape the first pass calls slower or faster is measured again with 7
   runs on windows the first pass did not use, inside the set's block, so the
   proxies' exact-URL caches cannot answer them; only a move that holds is
   reported. Loki's results cache can still answer the re-measured cold run from
   the first pass's overlapping extents: its counters mark that run cache-served,
   and the row then keeps the first pass's cold columns (`cold_from_first_pass`), so a
   cache-served cold is never printed as a plain number or put in a ratio.
6. `comment.py` updates one sticky comment and sets the check.

Reproduce it locally (it never touches the e2e stack). Loki's limit is 12 GiB
by default. A lower one saves memory on a laptop that also runs that stack, but
Loki may then be killed, which stops the run and is named in `loki-deaths.json`.
Measured on 2026-12-28: one set at 1h peaked at 2.8 GiB; 14 shapes at 1h and 3h
in one profile peaked at 5.8 GiB; two shapes at 1h and 3h were killed at a limit
of 3 GiB. 7 GiB is enough for one set at 1h, not for every selection. The seed is
the peak (5.9 GiB with about 4 h of it); the profiles, on a new Loki process, stayed
below 2 GiB:

```bash
python3 bench/ab/pr_smoke.py --base origin/main --out /tmp/ab-smoke --loki-mem 7g --vl-mem 4g
python3 bench/ab/pr_smoke.py --same-build --out /tmp/ab-aa ...   # A/A: the noise floor
python3 bench/ab/pr_smoke.py --base origin/main --out /tmp/ab-smoke --refresh-s 60 --refresh-runs 5
                                  # + the refresh pass (60 s is a multiple of every range's step); adds requests,
                                  # so it is off in CI
python3 bench/ab/pr_smoke.py ... --end 1790000000   # pin the first set's end for a reproducible run
```

What to look at on the result (`comment.md`, `summary-<set>.json`, `meta.json`):

- Loki's cold column: a dagger means its own counters say a cache answered. If many
  rows carry one, Loki's cache answered them (a window an earlier request of the
  query covered) or the stack is not fresh.
- Loki's `cache` counters on the warm runs (`raw-<set>.json`, `summary-<set>.json` rows
  `cache.<target>.warm`): entries found there are expected, since run 0 stores its
  result and the next window overlaps it, as for a user refreshing a panel.
- `summary-<set>.json` is the set's final summary (confirmed rows included) and
  carries `isolated_windows: true`. Save that file to `results/`: `perf_evidence.py`
  records warm and refresh gaps only from summaries with this marker, because the
  weekly run's sets share windows.
- The cold, warm and refresh columns together: a proxy that is close to Loki cold
  but far behind on warm or refresh is a cache problem, not a query-cost one.
- `meta.json` `windows`: one block per set; no two sets share an `end`.
- The refresh columns exist only with `--refresh-s`; `perf_matrix.py --refresh-s 60
  --runs 5 --end <e> --set <set> --target ... --out refresh.raw.json`, then
  `perfreport summarize raw.json ... --refresh refresh.raw.json`, does the same by hand.

### The baseline run

On a pull request into `main` that carries the `baseline` label, or whose shipped diff is big (see "Baseline run" in `CONTRIBUTING.md`), the smoke measures every shape of every set (`selection.py --all`) at the smoke's ranges instead of the selected ones, with a 90 minute budget (about 35 minutes on a hosted runner). `pr_smoke.py --baseline-candidate DIR` then writes `over-2x-loki.json` (the committed list with the set × range pairs this run measured replaced by this run's rows), `acceptance-day.json` (one day, in the shape of an entry of `history/acceptance.json`; a report, because `acceptance.json` is rebuilt from the history lines by every weekly run), `candidate.md` and `meta.json`, and the comment ends with a "new baseline candidate" section. The CI job uploads DIR as the `perf-baseline-candidate` artifact. Nothing is written under `history/`: a person can copy `over-2x-loki.json` over the committed list in a pull request (the conformance gate checks it against the registry locks). The profile is the smoke's (4 runs, 1h, the smoke's line rate), not the weekly run's (7 runs, up to 24h), so the numbers show the direction, and the 24h and 7d rows of the committed list stay as they are; the weekly run that follows the merge writes the real new distribution.

### Reading the comment

| column | meaning |
|---|---|
| icon | ❌ broken (base answered 200, PR does not) · 🔴 slower, confirmed by the re-run · ✅ fixed (base failed, PR answers) · 🟢 faster · ⚪ within noise |
| base p50 / PR p50 | warm p50 over runs 2..n; a bold status is an HTTP error |
| change | PR p50 against base p50 |
| Loki p50 | Loki direct, same window |
| PR ÷ Loki | the PR's time as a multiple of Loki's; bold when the PR is more than 25% and 50 ms slower |
| result vs Loki | ✅ same answer (or the same series with a sum within 1%) · ➖ differs, as the base already did · ⚠️ differs, new in this PR |

Rows that did not move are folded into "unchanged", so the visible table is
what the change did. The collapsed sections hold cold (first-run) timings —
what a user opening a panel sees, since warm timings on both sides are
helped by caches — and the reason each shape was selected.

A row the pull request adds above 2× Loki, or makes worse, is listed in a
⚠️ section right under the title (see "Above 2× Loki" below); a collapsed
section lists the rows that are above 2× already. A locked row (see
"Acceptance tiers and the registry lock" below) the pull request takes above
its bound comes first, in its own 🔒 section, and a collapsed 🟡 section lists
the rows that lost their place below Loki.

The check fails on ❌, on 🔴 and on ⚠️ (a new difference from Loki). A run in
which VictoriaLogs restarted is invalid and fails with a request to re-run; a
run that could not finish posts what stopped it. A shape counts as slower only
beyond 30% and 100 ms of the base's p50, and only if the 7-run re-measure
agrees. The thresholds come from A/A runs (`--same-build`: one build as both
targets) of 29 shapes on the seeded stack. On the 4-run first pass the median
move is about 25% and single shapes move up to +73% (+327 ms); two runs had 7
and 2 shapes cross both thresholds. Every shape the 7-run re-measure on fresh
windows took again (6 across both runs) came back within noise (largest
remaining move 15%); the run that re-measured both directions ended with 29
of 29 unchanged. The absolute floor keeps a 20 ms query
from flapping, and the re-measure keeps a single slow request from failing a
pull request. The check is not a required status yet: make it
one once the daily history confirms the noise floor on hosted runners.

### How shapes are selected

Nothing maps paths to shapes by hand. Each shape lists the registry items it
measures (`covers`); registry items name their implementation (`where`,
`seen_in`, `implementation`, and each endpoint's handler in
`conformance/registry/generated/proxy/implementation.json`), and a case links
to the behaviours it proves. A changed file selects every shape whose items,
or the items those link to, name it:

| changed path | runs |
|---|---|
| `internal/`, `pkg/` Go (not tests) | the shapes whose items name the file, plus the smoke subset of `control` |
| an endpoint handler only (for example `proxy.go` for `loki_api_v1_query_range`) | the smoke shapes of that endpoint — nearly every change touches the handler |
| `cmd/`, `go.mod`, `go.sum` | the whole `control` set |
| `bench/ab/shapes.json` | the shapes added or edited, plus smoke |
| the harness (`bench/ab/*.py`, the compose files, Loki config, log generator, this workflow) | the smoke subset |
| anything else, including the `Dockerfile` (the runs build host binaries) | nothing |

A pull request run measures its shapes at 1h (a required runtime proof, at each shape's ranges up to 48h). A
shape that declares its own `"ranges"` in `shapes.json` (a subset of its set's ranges, up to 48h) is measured
at them whenever a pull request selects it, and only it: the selection carries them as `cells`, the shard
that holds it seeds the longest of them (26 hours for 24h, about 6 minutes, counted as `DAY_SEED_COST` in the
shard plan), and `perf_matrix.py --cells-plan` runs it at them while the run's other shapes stay at 1h. The
label browser shapes of `metadata-inventory` (explore and refresh labels, with and without a selector) run at
1h, 6h and 24h this way, so a label, metadata or cache change is judged by the warm lock of
`semantics/label-browser-moved-window-from-memory` at 24h, where its 50 ms floor can fire.

`python3 bench/ab/selection.py --base origin/main` prints the selection and
the reason for each shape. `selection.py --check` runs in the conformance gate
and fails when a shape outside `control` cannot be reached from any code —
the fix is an implementation site on the registry item it covers, not a path
list here.

### Adding a shape

1. Add it to the set for your change in `shapes.json` (`name`, `query`, and
   `headers` / `instant` / `logs` / `limit` (a log query's entry limit, default 1000) as needed) with `covers`: the registry
   cases, behaviours or translations it measures. Add `"smoke": true` only to
   a `control` shape that should run on every code change.
2. `python3 bench/ab/selection.py --check` and
   `python3 conformance/scripts/perf_evidence.py --check` must pass.
3. The pull request that adds it runs it (it is "added or edited"), and every
   later change to the code its items name runs it again.

A shape may use `case_id` instead of `query` to reuse a successful
`query_range` case in `test/e2e-compat/query-semantics-matrix.json`. The loader
rejects an unknown case or a second query definition. This keeps the quality
contract's expression and the measured expression identical.

### The daily report's perf smoke

`.github/workflows/daily-report.yaml` runs `daily.py --smoke` once a day on
`main` (`perfhistory smoke-write`, `test/perf/history/smoke.go`): the first two shapes of every set (each set lists its
headline shapes first) at 1h and 6h, three runs, cold and warm, under both Loki
profiles, against the newest release and Loki, on a seeded window of about 6h.
A set with neither range is left to the weekly run. Its history is kept apart:
`history/daily-smoke/<set>[.<profile>].jsonl`, one line per set and profile per
day in the format below. The weekly run, its trend, ratchet and above-2x list,
`perf_evidence.py` and the README never read it.

The smoke is red when a row is above 2x Loki (cold or warm, either profile)
or a row of the weekly ratchet (`history/ratchet.json`, read only) lost it: a
different result or a new error at once, a cold run slower than Loki's
computed cold on two smoke days. A first ask above its absolute bound and a
cache reuse that dropped against the previous smoke day turn it red too. It writes
`smoke.json` and `smoke.md`, which the daily report folds into its summary and
pull request.

Every run of `daily.py` (the smoke and the weekly run) reads each proxy's
`/metrics` around each request (`perf_matrix.py --proxy-metrics`, `reuse.py`):
VictoriaLogs calls, in all and per VictoriaLogs endpoint, and bytes, cache
lookups and hits per semantic layer (`loki`, `vl`) and tier, CPU and
translations. Summary rows carry them per target as `reuse`: the first run
(cold), the median of the later runs (repeat: the window moved by a minute) and
the refresh pass.

The same metrics scrapes retain the proxy's absolute `process_resident_memory_bytes`
as `rss_before_bytes`, `rss_after_bytes`, `rss_max_sampled_bytes` and `rss_samples`.
The maximum is over the available boundary samples, not a continuously measured
peak or per-request allocation. RSS is never subtracted like a counter. Missing
RSS in an older build stays unavailable, including in repeat medians. No extra
load is generated for these measurements.
Required runtime proof checks each planned profile, set, shape, range and target.
Every run must have a measured timing, readable response and seeded input history.
Each required shard configures its isolated Loki retention, accepted sample age and
VictoriaLogs retention from the age of its oldest fixture plus two hours. Its
per-profile Compose overrides preserve the selected backend commands. Historical
metadata controls also seed their actual offset windows. When the base rejects
a query and the PR returns Loki's successful answer, the report retains the
rejection timing and records base-relative cost and speedup as unavailable.
The same holds when the base fails on the query with the server's own internal error
(a `500` whose body is exactly `Internal Server Error`, recorded as an `answer_proof` of
`failure:<fingerprint>`): it counts as evidence only as a whole, that is, every run fails
the same way, and in every run the PR and Loki answered with equal results. One run that
answered, a different failure, any other status (`502`, `503`, `504`) or body (a plugin
or gateway text, an HTML page), a PR that differs from Loki, or a failing PR leaves the
samples incomplete, so a transient fault of the base is never read as a fix. A ranking
that ties (several series with equal values) can make the PR and Loki pick different
tied series over a range; choose a shape whose ranked values are distinct, or an
instant query, when the shape must also match Loki's series.
Each proxy CPU delta needs two finite, nonnegative, monotonic counter values. A
measured zero survives aggregation. Missing or reset counters leave CPU unavailable.
The PR comment shows up to twelve shape/range/profile rows. Canonical final summaries
carry all measurements and identify the base and head commits. The fan-in checks
each shard against the selection and revisions before publishing its verdict.
The flushed cold resampler measures timing only. A resampled cold timing therefore
has unavailable paired resource cost and fails required resource proof.
Linux exposes RSS; existing non-Linux proxy builds expose Go `MemStats.Sys`
under the same process metric name, so their gauge is not measured resident memory.

The VictoriaLogs calls of a request are the proxy's own count of that request
when the build has it: `daily.py` starts a build that knows
`-debug-vl-calls-header` with it (`stack.probe_calls_header_support`), and the
answer's `X-Loki-VL-Backend-Calls` is the calls that request started, so the
proxy's background calls (health probes, the stream field inventory's refreshes)
are not in `vl_calls`; the counters' surplus is kept as `background_vl_calls`. A
build without the flag (the baseline release, until it ships it) is counted by
the counters, background work included.

The smoke measures two repeats apart (`perf_matrix.py --exact-repeat`, smoke
only). The exact repeat asks each proxy the same request twice in a row at a
settled window (`EXACT_REPEAT_AGE`, older than the proxy's
`-query-range-freshness`, inside the seeded data) and keeps what the second
cost: 0 VictoriaLogs calls expected, and red when a row's calls rise above the
day before. The repeat that moves the window by a minute legitimately reads the
buckets it lacks, so it is judged by the bytes it reads (red when they grow past
1.5x and 4 KiB over the day before) and by a layer and tier's hit ratio (red
when it fell by more than 0.1); its calls are reported, not judged. The smoke
keeps the candidate's reuse per row in `history/daily-smoke/reuse.jsonl`. Not
measured yet, for want of a metric: allocations per request, plan and
translation cache hits, and the reuse of proxy-evaluated operators.

```bash
python3 bench/ab/daily.py --out /tmp/ab-smoke --smoke
```

### Every day: the full run and its history

`.github/workflows/perf-daily.yaml` runs `daily.py` at 03:17 UTC (and on
manual dispatch) on a fresh runner: the newest release tag vs `main` vs Loki,
every set over its own ranges up to 24h, 7 runs, on a seeded window of about
24.4h (24h plus the runs' shifts and margin; about 25 lines/s, a batch every
30 s, about 2.2 M lines; fixed so days are comparable). The
release build's 24h ranges are capped at 3 runs. It writes:

| path | content |
|---|---|
| `results/daily-<set>.json`, `results/daily-<set>.loki-defaults.json` | the summary per set and Loki profile (`perfreport summarize` format) of the latest full run of every set, overwritten by the next one; git history keeps every run, and `perf_evidence.py` reads the newest run's summaries, of one commit and stamp, as evidence (`loki-defaults` first). A run of some sets, or a cut-down one, enters the history but leaves these files alone, so the README states one run. The `aligned` profile runs its range-metric shapes when a build supports `-align-queries-with-step` |
| `history/<set>.jsonl`, `history/<set>.loki-defaults.jsonl` | one line per set and profile per run, append-only (the first file also holds every line written before the profiles existed): date, `measured_at` (UTC start of the run, the same on every line the run wrote), `run` (the CI run id and attempt), commit, baseline, runs, validity, and one row per shape × range in the column order its `cols` names (proxy status, warm p50, cold, Loki p50, cold and status, result vs Loki, release p50, verdict vs release, and whether Loki computed its cold run or its results cache answered it) |
| `history/trend.md` | per set: proxy p50, day-over-day and week-over-week change (🟢/🔴 beyond 25% and 50 ms), Loki p50, proxy ÷ Loki warm and cold, result vs Loki and a 14-day sparkline |
| `history/ratchet.json` | the rows that were as good as Loki, one entry per set × shape × range; the run only adds to it |
| `history/over-2x-loki.json` | the rows above 2× Loki, one entry per profile × set × shape × range × mode (the rows listed before the profiles existed were measured with an unaligned proxy side and live in `loki-defaults`, the profile that measures that side; `aligned` is empty until a build supports `-align-queries-with-step`, then it fills itself); the weekly run adds a row after two consecutive full runs above 2× and removes one after two within 2× (see "Above 2× Loki" below) |
| `history/acceptance.json` | per run of the history (a day with two runs has two entries) and per Loki profile, cold and warm: the rows compared and how many were below Loki, close to it, between 1× and 2× and above 2×, with the share below Loki and the share green (below Loki or close to it; the target is 95%) (see "Acceptance tiers and the registry lock" below); regenerated from the history lines every run (`perfhistory acceptance`, part of `weekly-write`) |
| `conformance/registry/generated/perf-evidence.json`, `conformance/reports/performance.md`, `gaps.md` | regenerated from the new results |

The files reach `main` through a bot pull request on the rolling branch
`bench/daily-perf` (never a push to `main`); a day that was not merged yet is
carried into the next day's pull request, so history has no gaps. Closing a
weekly pull request without merging does not drop its days while the branch
exists; delete `bench/daily-perf` to discard them. A run in which
VictoriaLogs restarted writes nothing and fails.

A scheduled run is skipped, with no new or updated pull request, when nothing
it measures changed on `main` since the commit the history's newest full
measurement was taken at (`perfhistory last-commit`; an open daily pull
request's days count). A full measurement is a line with 7 runs and every
range of its set up to 24h, so a cut-down manual run does not count; only the
sets in `shapes.json` count, and a set without a full measurement, or sets
measured at different commits, run the measurement. What it measures is the
proxy's code (`cmd/`, `internal/`, `pkg/`, `go.mod`, `go.sum`, without Go test
files), `bench/ab/` without its results, history, tests and README, the
stack's `test/e2e-compat/docker-compose.yml`, `loki-local-config.yaml` and
`log-generator.py`, and the workflow itself. A manual dispatch always runs, and
a history that cannot be read runs the measurement.

Each run also compares every set's newest history line with the earlier ones
(`perfhistory weekly-write`) and reports transitions, not the state many rows are
already in (rows that differ from Loki today do not alert again). Only full
measurements (7 runs, every range of the set up to 24h) count, on either side:
a cut-down manual run is recorded but neither compared nor a baseline. Every
full measurement is its own line, keyed by run (`measured_at`, commit, `run`): a manual
run on a day the scheduled one already ran is kept and judged, and "the previous line" is the previous run in
the order measured, whatever the lines' dates. Each row is
compared with the newest earlier full line that has it, and only sets in
`shapes.json` are looked at. A regression is a result that went `same` →
`differs` (only when Loki answered 200 in both lines: a Loki failure says
nothing about the proxy), a status that went 200 → an error Loki does not give
or to none, or a warm p50 slower beyond 25% and 50 ms that held for two runs
(both worse than the run before them) or that the same run's verdict against
the release newly calls `slower`. An improvement is the reverse of the first
two (a status that now answers 200 while Loki still gives that error is not
one), or a warm p50 faster beyond the same margin (one run is enough). A warm
p50 is compared with an earlier line's at the newer run's runner speed: the
median move of Loki's computed cold times (at least 50 ms) between the two
runs, over every set of the profile, at least 20 rows in common (else 1).
Loki's version and the seeded data are the same from run to run, so a hosted
runner that is slower or faster as a whole (0.5x to 1.7x between scheduled
runs) moves every target's times together and is no slowdown or improvement of
the proxy; the alert names the factor when it moved beyond 5%. The ratchet and
the bounds against Loki compare with Loki's time of the same run and need no
factor. Each
alert names the commit range to bisect, `<previous line's commit>..<newest
commit>` (a slowdown that held for two runs starts at the line before it
began). Rows where Loki did not answer 200 are listed apart as "Loki failed",
for information only.

A row enters `history/ratchet.json` when its newest line has the same result as
Loki, answers 200 and its cold run is no slower than Loki's cold run, and only
when Loki computed that cold run (`loki_cold_computed`, from Loki's cache
counters): never on warm p50, which for Loki is its results cache, and never on
lines written before the column existed. A ratchet loss is a ratcheted row that
differs from Loki (Loki answering 200) or fails (at once), or whose cold run is
slower than Loki's computed cold run beyond the margin in the newest line and
the previous full one (a cold run is one sample); it repeats every run until
fixed, with the range starting at the newest line the row was still as good as
Loki (or the commit it entered at). Rows leave the list only by hand; the run
counts the rows it did not measure (renamed or removed shapes), and an
unreadable `ratchet.json` is reported and left untouched. The weekly run takes
`ratchet.json` from `main` and adds to it: it carries an open daily pull
request's history lines, not its ratchet file, so a row removed on `main`
stays removed.

The run writes the alerts to `<out>/alerts.md` and `alerts.json` (not
committed: they describe one run) and the job summary and artifact hold all of
them. The weekly pull request body gets the first 50 entries (`alerts-body.md`,
regressions first) and a count of the rest, since a body is limited to 65,536
characters. A final step fails the job when there is a regression or a ratchet
loss, even when the pull request step failed, so the red run is the
notification. A failure of the alerts themselves is logged and the day is still
delivered. A pull request that edits the pipeline runs a cut-down measurement,
so it has nothing to compare; it never fails on alerts.

### Above 2× Loki

Any shape × range where the proxy is slower than 2× Loki, cold, warm or
refresh, is a defect, as serious as a wrong answer. `over2x.py` holds the one
definition the pull request smoke, the weekly run and `perf_evidence.py` share:

- above 2× Loki: proxy time more than 2 × Loki's time and more than 50 ms
  slower (the absolute noise floor of the daily report and `perf_evidence.py`,
  so 10 ms against 3 ms is not counted);
- only when the pair is comparable: both answer 200, and for the cold run,
  Loki's results cache did not answer it (its counters, or identical answers
  for moved windows). Loki's warm and refresh timings come from its results
  cache by design (that is what a repeat view of Loki costs), so they are
  compared as measured. A Loki error or timeout is not a proxy defect: it is
  recorded apart ("Loki failed") and never counted.

**Above 2× Loki and slower than the base build (owner 2026-12-24, decision 49 B).** The 50 ms floor above also let a
row of a few milliseconds through the pull request gate: a 24 ms base, a 72 ms PR and a 5 ms Loki (14× Loki, 3× the
base) was "known, within noise of base", because the gate's slowdown test needs 100 ms. The pull request gate
(`bench/ab/gate`, Go; `over2x.gate` is its adapter) now also fails a **cold or warm** row, as `worsened` with the note
"above 2× Loki and slower than the base build beyond noise (no 50 ms floor)", when:

- both builds and Loki answered 200 in the same run, Loki's cache did not answer a cold run, and the base build ran the
  profile's setting (the comparability rules above);
- the PR time is above 2× Loki's, with no 50 ms floor (a locked row: above its own bound);
- the PR time is at least 10 ms (`OverBaseMinAbs`, the one guard against 1-3 ms jitter: 1 → 3 ms is "3× slower" and
  means nothing), and the PR is slower than the base beyond the relative noise (`--noise`, 30%) and by at least 10 ms
  (`OverBaseMinDelta`). `OverBaseVariant` is `B`; `A` asks for more than twice the base instead (tested, not default).

**Closing judgement (`final`).** The first pass only names the shape (`over_base_pending`: not failing, it asks
`pr_smoke` to re-measure it). The merged comment and verdict (`comment.py`, after the re-measure) judge with `final`:
a finding that is still pending there, because no re-measure repeated it (a warm row the confirm pass did not replace,
a cold row without flushed samples), fails as `worsened` with `unconfirmed: true` and the note "not re-measured, so
not confirmed", so a missing re-measure never lets a row pass silently. `over2x.py replay --final` shows it on recorded
summaries. The gate is one `bench/cmd/gate2x -serve` process per run (the adapter starts it on first use); it also
answers `merge` (the failing findings of all profiles as one record per row, with the PR ÷ Loki ratio table) and
`cold_vs_base`. A missing Go toolchain, a failing binary or a bad answer stops the merge with state `error` (exit 3).
A row that did not get slower than the base build keeps its known/listed meaning. The refresh pass is not judged
(it has no re-measure). The rule never fails a row on its first measurement: the finding is `over_base_pending`
(it names the shape for the re-measure and fails nothing), the shape is re-measured (`pr_smoke.confirm` for a warm row,
the flushed samples of `cold.recold` for a cold one) and the gate runs again on the re-measured rows, in each Loki
profile on its own; only then it is `worsened`. A cold whose samples could not be taken stays pending. The
`perf-smoke` fan-in job runs `setup-go` because the merge calls the gate. Replayed on six recorded perf-smoke runs and the daily run of 2026-12-21 it flags 23 rows (variant A: 8); the pull
request that introduced it lists them with the other profile's ratio. `over2x.gate(..., over_base="")` is the old gate.

`history/over-2x-loki.json` is the list of rows above 2× Loki, one per profile × set × shape × range × mode.
It was seeded from the daily results of 2026-10-27 (`over2x.py seed`): 165 rows, 55 cold and 110 warm,
measured against the stack's Loki with an unaligned proxy side. The `aligned` profile needs a proxy build with
`-align-queries-with-step`, none had one, so it stopped running after 2026-10-28 and its frozen lines judged
nothing. A one-time migration (`over-2x-reseed --write` of the Python history script, removed since) moved those rows to `loki-defaults` (same proxy side, measured
daily) and replayed the history of 2026-10-29 to 2026-11-02 through the rule below: 165 rows became 67 (45
cold, 22 warm). Each weekly run (`perfhistory weekly-write`, full measurements only) keeps the list, symmetrically
(a pull request never edits it):

- a row is added once two consecutive full runs (in measured order; two runs of one commit, or of one day,
  count as two: each is a fresh stack and an independent sample, and the rule exists so one noisy sample
  decides nothing. Requiring a new commit would leave a pending row open for as long as main stays quiet, as
  the scheduled job does not run then) measure it comparable and above 2× (both answered 200, Loki's
  results cache did not answer the cold run, beyond the 50 ms floor). Its `since` is the first of the two
  runs. A row above 2× on one run only is a warning at the top of the weekly pull request body and a
  `::warning::` annotation ("pending add"), the way a listed row within 2× once is pending removal;
- a listed row is removed once two consecutive full runs measure it
  comparable and within 2× (a run where Loki failed, or its cache answered the
  cold run, does not count either way). The state comes from the history
  lines, so an unmerged weekly pull request does not reset it;
- a listed row's ratio is tightened when a run measures it lower, never raised;
- a row is judged by the history of its own profile, and only while that profile
  runs: when a set's newest line of a profile is older than another profile's
  (or has no like-for-like row), the profile is stale for the set, nothing in
  its frozen lines is re-judged, and the alerts say how many listed rows were
  not judged (`over_2x_stale`, `over_2x_unjudged`). When the align flag ships
  the `aligned` profile starts running and fills its own list by the same rule.

The body of the weekly pull request starts with `above-2× baseline: N rows ...; a new or
worsened row fails a pull request`.

In each pull request, `over2x.gate` compares the PR build's rows with the list
as committed on the base (so a pull request cannot list its own rows) and with
the base build in the same run, which decides first because the smoke's data
and ranges are not the weekly run's:

| kind | when |
|---|---|
| known | above 2× on the PR and on the base build within noise (±30% and 100 ms), listed or not; or listed and not worsened; or the base is comparable, just under 2×, and the PR is within noise of it |
| new | above 2× on the PR, not listed, the base not above 2× and the PR slower than the base beyond noise (or the base did not answer comparably) |
| worsened | listed, and the PR is worse beyond noise than both the listed ratio and the base build in the same run; or not listed, above 2× on the base too, and the PR worse than the base beyond noise |
| first measurement | above 2× on the PR in a profile whose base build did not run the profile's setting (the base lacks `-align-queries-with-step` in the aligned profile), not listed, and no comparable base in the other profile either: a warning section, never a failure |

Rule: a pull request fails only for a row it adds above 2× or makes worse. A profile whose base build is not
like-for-like has no base ratio of its own, so it cannot show that the PR added a row; its rows are classified by
the other profile's base-versus-PR comparison of the same set, shape, range and mode, provided both builds are
like-for-like there, answered 200, and the PR ran the same setting in both profiles. In that comparison "as slow on
base" and "proxy time within noise of base" are known, slower than the base beyond noise is new (worsened when the
base was above 2× too). The `base ÷ Loki` column then shows the other profile's ratio, named. The rows stay listed
in the collapsed "already" section with that reason.

A new or worsened cold or warm row is re-measured with the 7-run pass, like a
slower row, before it is reported. The confirmation pass has no refresh run,
so a refresh finding stands on the first pass. A cold one does too when Loki's
cache answered the re-run's cold run from the first pass's extents (each pass
has one cold sample): the row keeps the first pass's cold timings
(`cold_from_first_pass`). A row is above 2× when it is in either Loki profile (see
"Like for like"); the baseline file keys on the profile, and a finding names the profile
it was measured in. The comment's table gives both ratios, `not run` for a profile that did not run.
The mode is set in `perf-ab.yaml` by `--over-2x-loki`:

- `fail` (CI): a row the pull request adds above 2× Loki, or makes worse, fails
  `perf-smoke` (state `failed`, exit 1, title "above 2× Loki"). Rows already on
  the list are debt being paid down and do not fail a pull request; the list
  itself changes only by the daily rule (added after two consecutive runs above
  2×, removed after two within).
- `warn` (the script's default, for local runs): the same rows are a ⚠️ section
  at the top of the comment and `::warning::` annotations only. The weekly run
  only ever warns.

Two kinds of difference from Loki are not a proxy defect and the runtime proof accepts them, each for exactly what it
names. A `topk` or `bottomk` answer, alone or under `label_replace` calls (they relabel each ranked series and keep
its value), is compared by the ranked values at every step and the label names, not by which of
several series tied at the cutoff was kept: Loki's own pick between them changes with the spelling of an equivalent
query and between two asks of the same query (`bench/parity/differ.py diff_ranked`, `ranked_expression`; a wrong value, a missing or extra step and a different number of ranked
series still differ). A shape may name, in `shapes.json` as `documented_values`, the registry deviation its *value*
differences come from (B2 and F1-F4, counts of series: `metric-identity/structured-metadata-splits-series`,
owner-accepted; for F1-F4 the Loki engine oracle over a real window's lines gives Loki's answer with their
structured metadata and the proxy's without it);
only a `values differ` facet of a range or instant query is covered, and only while the registry case is documented,
owner-kept or upstream. The Loki reference of a pull request run waits 180 s per request, as the daily run does: a
first ask on a fresh Loki answered B2 at 1h after more than 90 s.

A whole Loki request that closes the connection without an HTTP answer is handled like a timed-out reference:
its status stays `0` and its failed elapsed time is retained. The existing partition proof must compute every
point on the original grid and pass the smaller whole-request cross-check; an incomplete piece or a wrong
answer still fails the proof. Other transport failures are not treated as this disconnection. Later runs and
confirmation passes record `loki_disconnected` when they skip that whole request and compute its pieces instead.

A difference the base has too does not fail the pull request (`pr_smoke.same_difference_on_base`). Such a row's
original-window answer differs from Loki on both builds, and the base's facets (each kind, detail and example) equal
the PR's. The row is listed in the comment under "Differs from Loki on the base too" and in `verdict.json` as
`runtime_base_differences`. Its cause is the base's, and `bench/ab/base-differences.json` names it by set and shape,
with the issue and the open registry case that track it. A row that is not listed there, or is listed without an
issue, fails. The row is accepted only on a run that measured two revisions (not `--same-build`) and has no other proof
problem. It also fails in four other cases:
- only the PR differs;
- the base's facets are any other;
- the measured PR answer differs from the base's (`parity_vs_baseline`);
- the Loki reference is incomplete or was skipped, which fails both builds alike.

A pipeline error (HTTP 400 `pipeline error: '<type>' for series: '<series>'`) quotes one series of Loki's first
erroring step, chosen at random by Loki's engine (`quality/pipeline-error-series-chosen-at-random`). A shape that
declares `error_series` in `shapes.json` (its log query, the metric's range in seconds and whether the error labels
are visible to a log query) has a `400 with different text` facet checked against the same Loki
(`bench/ab/error_series.py`): the same type and text after the series, the proxy's series carrying that `__error__`,
Loki's first erroring step found by asking growing windows from the request's start, and a line with exactly the
series' labels in that step's window. Only then is the facet marked with that case; anything else still differs.
E6, E7, F1-F3 of `json-parser-error-fail-fast` and the control's `json rate by level (no filter, no drop)` declare it
(F2's log query keeps its `label_format`: the series Loki names carries the label it writes).

To clear a flagged row: fix the path so the shape is within 2× Loki (target 1×)
on cold, warm and refresh, and check the comment's PR ÷ Loki column; a row the
re-measure does not confirm is gone on the next push. A row that is above 2×
on the base build too and not made worse is already known and does not need
clearing in this pull request. Adding a row to the list by hand needs the
owner's approval. `python3 bench/ab/over2x.py replay summary-<set>.json ...`
shows what the gate says about saved summaries; `conformance/reports/performance.md`
lists the current rows under "Above 2× Loki (must fix)".

#### First ask, state not built

Some cold runs are a first request for a selector on a proxy that holds no
state for it yet, which Loki answers from a structure it built at push time:
the Drilldown patterns of a service or an environment (`DP1`, `DP2` at 1h),
which Loki's pattern ingester mined while the lines arrived and the proxy,
which has no ingest path, mines from the lines it reads from VictoriaLogs.
Such a shape carries `first_ask_max_s` in `shapes.json` (`{range: seconds}`):
its cold run at that range is held to that absolute bound instead of Loki's
time. `over2x.summary_pairs` and `history_pairs` leave it out of every ratio
judgement (above 2×, bands, locks, ratchets, the pull request gate); the
daily smoke reports it under "First asks" and is red when it takes longer
than its bound; the weekly run takes a listed one off the above-2× list. Its
warm and refresh runs, and its other ranges (served from the state the first
request built), keep the 2× bound. A bound is set from measured runs of the
shape on the stack, and only for a request whose speed rests on a structure
Loki builds at ingest.

The pattern ingester builds its state from incoming logs. Recreating Loki on
the same storage after the seed leaves the new pattern ingester empty.
For DP1, DP2 and DP3 at 1h, 6h and 24h, the seeding profile records each
Loki request before the flush using the same mechanism as detected labels.
Only a nonempty successful response for that URL and headers can supply
the reference. The raw row records `loki_source: "pre-flush"` and the
latency measured during recording. Both proxies still run on the measured
stack. The fresh-process line count check still runs for every profile.

For the first multi-range `drilldown-patterns` runtime matrix, both builds
must finish the same preparation before the next range starts. After the
first 1h request, `--settle-pattern-history` waits for the selector build.
After the shifted 1h requests it waits for both history counts to finish.
If both builds report the selector above the build cap, the test keeps that
path. Failed work, a timeout, missing evidence or inconsistent states stop
the comparison. The check polls proxy metrics only. It adds no query to
Loki or VictoriaLogs and leaves confirmation and refresh requests unchanged.
A build run with `-patterns-full-range=false` (the stack's setting) counts no
history ahead and never emits the prewarm counter, so the history wait skips
it (`--patterns-full-range-off`, set by `pr_smoke.py` from the build's flags);
its build wait stays. The wait is the Go command `test/registry/cmd/settlepatterns`;
`settle_pattern_history` in `perf_matrix.py` only starts it.

The raw and summary JSON field `pattern_waits` records the states, time
waiting outside requests and cumulative process counter changes from the
first 1h request. These include background work. The two snapshots overlap,
so do not add them. The 6h and 24h times measure the first request for that
range after the shorter window. A process started directly at 24h can use
a different pattern set. Compare the full answers and preserve the first
request timings when investigating this difference.

For docs, read `history/<set>.jsonl` (one JSON object per line; zip `cols`
with each row) or reuse `history/trend.md` as is. A pull request that edits
the daily pipeline runs a short version of it (control set, 1h, 3 runs) that
writes the files on the runner and shows the trend in the job summary.

### Acceptance tiers and the registry lock

The owner's rule (2026-10-28): "our rule's acceptance is max 2× Loki worst
case, but in general acceptance should be close to Loki — same or worse in a
minority of cases — and below Loki for most queries", and up to 2× is accepted
only where going lower is high effort now. Each comparable row (the
definitions of "Above 2× Loki" above) falls in one band, beyond 25% and 50 ms
(`over2x.band`):

| band | meaning | acceptance |
|---|---|---|
| below Loki | Loki is slower beyond noise | the target for most rows |
| close to Loki | within 25% or 50 ms of Loki | accepted |
| 1–2× Loki | slower beyond noise, not above 2× | accepted only with an `effort_exception` on a registry item the shape covers; otherwise listed, flagged for review |
| above 2× Loki | the definition above | a defect (the list above) |

Every registry item a shape covers carries a `perf:` block in its own file
(the form is in `conformance/scripts/registry_io.py`; the conformance gate
checks it):

```yaml
perf:
  max_ratio: 2.0                 # the hard bound, never above 2.0
  target_ratio: 1.0              # below Loki; between it and max_ratio needs an effort_exception
  modes: [cold, warm, refresh]
  locked: true
  locked_since: '2026-10-27'
  effort_exception: null         # or reason: '...' and follow_up: '...' on two indented lines
```

An item is locked once every comparable row of its shapes measured within its
`max_ratio` in every mode on the weekly run. The locks were seeded from the
daily results of 2026-10-27 (`over2x.py locks seed`): 29 of the 68 covered
items, which lock 110 cold and 201 warm rows (the weekly run has no refresh
pass, so refresh is bounded only in `perf-smoke`); the 39 others have a row
above 2× (they stay on the above-2× list) or no comparable row. A row
(set × shape × range × mode) is locked when any item that covers its shape is
locked for that mode, and its bound is the smallest `max_ratio` of those
items. Locks are set by people, in a pull request: the weekly run lists the
unlocked items whose rows were within their bound on its run and the previous
one ("Ready to lock"), and `python3 bench/ab/over2x.py locks lock <id>` locks
one after checking the latest daily results (it refuses an item with a row
above its bound). The weekly pull request never edits the registry. The
conformance gate fails a `perf:` block that is malformed, a `max_ratio` above
2.0, a covered item without a block, and a locked item that covers a row on the
above-2× list.

What the lock does:

- **Daily run** (`perfhistory weekly-write`): a locked row above its bound is a
  regression, so the run turns red. A warm row (a p50 of seven runs) counts
  after one run. A cold row (one sample) counts when the previous full run was
  above too; the first time it is listed as pending. The noise floor and the
  comparability rules are those of "Above 2× Loki", so a row where Loki
  failed, or where Loki's cache answered the cold run, never counts.
- **Pull requests** (`perf-smoke`): the locks as committed on the base
  (`over2x.bounds_at`, so a pull request cannot unlock its own rows) judge a
  locked row at its bound in the same gate as above. A new or worsened locked
  row is re-measured and then listed in the 🔒 section. Whether it fails the
  check follows `--over-2x-loki` (`warn` today).
- **Lost below-Loki**: a row that was below Loki (the previous weekly run, or
  the base build in the same pull request run) and is above Loki now, both
  beyond noise, is flagged, never failing.
- **1–2× rows**: the daily alerts and `conformance/reports/performance.md` list
  them with the items whose exception accepts them, or as flagged with none.
  No exception is seeded: the registry names no high-effort cause for today's
  18 rows (two of them, "A explore volume, 2 filters, drop" over 6h and 24h
  cold, are on locked items).

The distribution is ratcheted on the weekly run: on the rows comparable on both
runs, against the previous full run and the full run a week earlier, the share
below Loki may not fall by more than 3 points and 5 rows, and the count above
2× may not rise by more than 2 points and 5 rows; a move beyond both margins is
a regression. A row moves to a worse band there (and is flagged as lost
below-Loki) only when the proxy's own time got slower beyond 25% and 50 ms, so
Loki's cache timings and rows that cross a band edge by a few milliseconds do
not count. Because the week-earlier comparison holds for seven days, a real
move keeps the weekly run red for up to a week unless it is fixed: that is the
ratchet, not a flaky run.

Replayed on the history of 2026-10-21 to 2026-10-27, the share below Loki moved
by at most 2 points (6 rows) from one day to the next and no day trips the
distribution ratchet (on 2026-10-22, 30 warm rows crossed the 2× line, 22 of
them with the proxy's own time within noise). The same replay with today's
locks flags 36, 53 and 54 locked rows on 2026-10-22, 10-23 and 10-24 (rows that
became fast by 2026-10-27, so a revert of those speedups is a regression) and 0
on 2026-10-27; going from the 2026-10-27 run back to the 2026-10-24 one trips
the ratchet (warm rows above 2× Loki 98 → 195 of 462). In pull requests,
reverting #758 trips 5 locked rows (J1 to J5 of `json-error-split`).

The weekly pull request shows the distribution with the owner's targets (most
rows below Loki; no row above 2×) under "Acceptance versus Loki", and
`conformance/reports/performance.md` shows it over the latest run of every
shape × range, with the lock state of every item. `python3 bench/ab/over2x.py
locks status` prints the locks, the locked rows above their bound, the 1–2×
rows and the distribution for the saved daily results.

To clear a flagged row: make it faster than Loki; when that is high effort now,
add an `effort_exception` to the item, quoting the evidence (what VictoriaLogs
cannot do, the measured cost) and the follow-up that would bring it below Loki,
in a pull request the owner reviews.
