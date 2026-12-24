# Visual proof for a pull request

Each eligible product PR carries before/after Grafana screenshots of the panels it affects,
with Loki as the reference, plus a comparison of the panel data Grafana
receives. This folder is the reusable tooling.

The numeric-equality log and count pages exercise `status=2e2` after JSON:
the numeric value is 200; these are clean-result regression views. The
`explore-numeric-equality-error-logs` page uses `status=1s` on integer values
to show conversion-error rows retained like Loki. Its automatic histogram
adds `| drop __error__`, an extra-stage combination still tracked by the open
numeric-error registry case; keep that difference visible.
They exclude `query_semantics_run_id` streams, keeping isolated matrix fixtures
out of the common visual dataset when the local Loki reference exposes those
streams together. All three pages link the existing numeric-equality/error registry cases;
CI captures main, PR and Loki through the same capture and comparison tooling.

What runs, on an isolated stack (own compose project `vp`, own ports, never
the e2e stack):

| piece | what |
|---|---|
| `stack.py up` | Loki + VictoriaLogs in Docker (via `bench/ab/stack.py`), the **main** proxy (built from `--main-ref`, default `origin/main`) and the **PR** proxy (built from the working tree) as host processes with the flags of the e2e `loki-vl-proxy-patterns-autodetect` service (the profile Logs Drilldown opens by default), and Grafana with the pinned plugins of the e2e compose. Datasources: `vp-main` "Loki (via VL proxy main)", `vp-pr` "Loki (via VL proxy)", `vp-loki` "Loki (direct)". |
| seeding | the e2e log generator's backfill, once, ending at a fixed minute (`state.json: end`); no live generator, so the data is static and all datasources see the same window. VictoriaLogs gets `--hours` (default 24; use 168 for 7d), Loki only the last `--loki-hours` (default 1.5: Loki on a laptop stalls on longer backfills), so ranges beyond that compare main vs PR only. Loki runs with `docker-compose.visual.yml` on top of the e2e config: the seed is flushed (Loki's index/stats counts flushed chunks only) and the flushed chunks stay in its ingesters (`-ingester.chunks-retain-period`), because Loki answers detected_labels from the streams its ingesters hold and answered a flushed seed with `{}`; Loki's index/stats results cache is off (`-querier.cache-index-stats-results=false`), because it answered a window inside a cached one with the cached stream count and pro-rated entries, so the same window differed with the capture order and the time since the seed. |
| `spec.json` | the page list (profile `drilldown+explore`): Explore graphs and log view for the query shapes under test, the label browser, and the Logs Drilldown landing, service logs, labels, label values, fields, field values and patterns pages, and Explore Live tail (plain and `| json` filtered) through the proxies as Loki-type datasources. Edit `pages` for a PR; query shapes come from `bench/ab/shapes.json`, or an Explore entry's `case_id` reuses a successful query_range case from `test/e2e-compat/query-semantics-matrix.json` instead of a second `query`. |
| `capture.spec.ts` | Playwright: per page, range and datasource, opens the page with an absolute window, waits for the backend traffic to settle, saves a screenshot and every `/api/ds/query` body and response plus datasource resource calls (so Drilldown's internal queries are covered). |
| `stack.py live-start` / `live-stop` | the e2e generator in live mode, writing every line to both Loki and VictoriaLogs (mirrored) so Live tail sees the same stream on all three datasources. Start it only around the tail capture; static ranges are unaffected (they end at the seed end). |
| `compare.py` | matches the captured requests of main, PR and Loki and compares series sets, point values (rel. 1e-9) and timestamps; main vs PR must be identical. Loki is compared for the ranges it holds; a topk or bottomk answer is compared by its ranked values at every step (plus the label names and the schema of the series both sides have), not by its series set, because Loki keeps an arbitrary one of the series tied at the k-th place. A difference from Loki that is by design is listed as *explained* with its reason, never counted: each rule removes only that difference and the rest must match exactly (detected_fields and log labels: Loki's `_extracted` suffix and the proxy's `status`/`data` mirrors; detected_labels: sampled cardinality (Loki counts every stream its ingesters hold, the proxy samples the last 5 minutes), the names must match; index/stats: bytes and chunks, streams and entries must match, and every index/stats difference names both sides' four numbers; index/volume: byte values, the series must match; drilldown-limits: each backend's own configuration). An answer the PR proxy gave at a raised step (its frame notice `step raised from R to E to fit the query limits`, registry case `limits/range-metric-step-adapt`) is not compared with Loki's answer at the requested step. It is compared with Loki's answer to the same query at the effective step E on the effective bounds. `capture.spec.ts` records that Loki answer, together with the PR proxy's own `X-Proxy-Step-Adjusted` header for the request (read through Grafana's data source proxy), in `loki.json` (`step_references`). The answer passes only when all of these hold:
  - the page declares the case in `spec.json` (`fixes`);
  - the header names the same two steps;
  - every timestamp lies on the multiples of E;
  - the answer equals the reference exactly (series, timestamps, values to the same tolerance, the frame schema without the warning).

  The base's rejection of the request is then recorded as a corrected base rejection. A missing or failed reference, another step in the header, timestamps off the grid, a page that does not declare the case, or any difference still fails. Patterns are *history-dependent* (mined from the queries the proxy served) and listed apart. The bodies of resource requests that differ (main vs PR, PR vs Loki) are kept in `compare.json` (`main_pr_bodies`, `loki_bodies`: at most 12 per page and range, 2000 characters each), because the run's artifact holds no raw captures. Writes `compare.md` / `compare.json`. |
| `montage/` (Go, `go run ./visual/montage $OUT` from the bench module) | `montage/<page>-<range>.png` (main, PR, Loki side by side, downscaled, at most 300 KB each) and `pixeldiff.json` (share of pixels that differ main vs PR). |
| `plan.py`, `ci_run.py`, `visual_comment.py`, `publish.py` | the per-PR CI run, see [In CI](#in-ci). |

## Run

```bash
OUT=/tmp/vp-out
python3 bench/visual/stack.py up --out $OUT --hours 168      # ~40 min for 7d of data; --hours 24 is quick
cd bench/visual && npm install                               # once
END=$(python3 -c "import json;print(json.load(open('$OUT/state.json'))['end'])")
PAGES=$(python3 -c "import json;print(','.join(p['id'] for p in json.load(open('spec.json'))['pages'] if p['kind']!='tail'))")
GRAFANA_URL=http://127.0.0.1:33002 VP_OUT=$OUT VP_END=$END VP_PAGES=$PAGES npx playwright test   # static ranges
python3 stack.py live-start --out $OUT                       # Live tail: ~25 s of mirrored streaming
GRAFANA_URL=http://127.0.0.1:33002 VP_OUT=$OUT VP_PAGES=tail-env,tail-json-filter VP_RANGES=live npx playwright test
python3 stack.py live-stop --out $OUT
python3 compare.py $OUT          # exit 1 when main and PR differ
(cd .. && go run ./visual/montage $OUT)   # from the bench module
python3 stack.py down --out $OUT
```

`stack.py up --no-level-label` seeds rows whose level lives only in the line (no `level` stream label), the data the
detected_level routes that read the body answer. The `lvl-` pages of `spec.json` are the level-filter proof: Logs Drilldown
service pages with a level pill (`levels` is the page's `var-levels`, `serviceName` picks another service than
`vars.service`) and Explore pages for each level filter form, volume by detected_level, keep and drop of the level labels.
Run them on the default stack and again on a `--no-level-label` stack; pages named `-stored` answer with data only on the
first, pages named `-bodyonly` only on the second (Loki too). The CI stack is the default one, so the `-bodyonly` pages come
last in the spec, where the capture budget drops them first. The Drilldown pill is `var-levels=detected_level|=|error`
(`detected_level|=~|error__gfp__warn` for several levels), the form the plugin's own URLs use (logs-drilldown v2.6.0,
`src/services/extensions/links.test.ts`); it renders as `| detected_level="error"` before the parser stage. The landing page
ignores `var-levels`, so it has no pill page.

`stack.py up --skip-seed` restarts the proxies and Grafana on data seeded earlier. Filters: `VP_PAGES=explore-B,dd-fields VP_RANGES=15m,1h`, `WORKERS=2`.

Pages that share a service (`service_name` in their query, or the Drilldown page's service) run in one worker, queries first and the Drilldown pages after: the proxy mines Drilldown's patterns from the queries it served, so two workers interleaving must not decide what a page sees (`tests/test_capture_worker_groups.py`).
Outputs: `$OUT/shots`, `$OUT/data`, `$OUT/montage`, `$OUT/compare.md`,
`$OUT/pixeldiff.json`. Before pushing images, keep each montage at or below
about 300 KB and host them on the `pr-visuals` branch under `pr-<number>/`,
then embed them from the PR description with
`https://raw.githubusercontent.com/ReliablyObserve/loki-vl-proxy/pr-visuals/pr-<number>/<file>.png`.

The e2e-ui spec `explore-json-filter-panels.spec.ts` (`@explore-core`) runs on
this stack too (`GRAFANA_URL=... EXPLORE_WINDOW_END_MS=$((END*1000)) npx
playwright test --grep @explore-core` from `test/e2e-ui`).

Reading the results: the pixel-diff score counts every changed pixel, including
the datasource name in the page header (the three datasources have different
names, and a longer name moves the time picker), so a small non-zero score on
an otherwise identical page is expected; `compare.md` is the proof, the images
are for the eye. A Grafana whose Loki plugin process dies under memory pressure
(very large breakdowns over 7d) answers `plugin unavailable`; the capture
repeats such a page load up to three times, and a request that still fails is
listed by `compare.py` as one-sided.

A response the browser cannot hand over (a very large answer: the 6h `sum by (span_id)` / `sum by (trace_id)`
requests of `dd-fields`, answered 200 with no readable body) is recorded with `body_unavailable` (the reason) and
`content_length`. `compare.py` keeps the request key of every such answer per side: where the base and the PR both
lost the same request the row reports `unreadable_both`, leaves it uncompared and the gate only warns; a request the
base read and the PR did not, or a PR page that never settled, still fails (`settled_pr` false). A page that settled on
neither side with the same points and no difference also warns ("neither side settled") instead of failing the PR.

The capture records a page only after every answer it is reading has been read (`settle` counts requests, not the
reads of their bodies). A request the page itself cancels (Chrome `net::ERR_ABORTED`; Logs Drilldown cancels the volume
panel's `sum(count_over_time(...)) by (detected_level)` query on some level-pill pages, on Loki direct too) is recorded as `aborted` whether the cancel came before or after the response headers, so
it never turns into an unreadable body or a vanished request. `compare.py` treats a request cancelled on both sides as
equal, and one cancelled on a single side and answered on the other as reported, never gated ("request cancelled by
the page"): which of the answer and the cancel comes first is a race of the page. A request one side never made is
still a difference.

Logs Drilldown (2.5.2) crashes a breakdown page with Grafana's "Plugin failed to
load" when a breakdown query is answered before the page's first time-series
panel module has loaded (the app's legend sync calls the panel's field-config
update while the panel plugin is still missing). A fresh browser context loads
that module on every capture, so a fast answer, such as a proxy cache hit on a
re-load, loses the race on any datasource, Loki direct included. The capture
therefore lets the data queries of a Drilldown page wait for that module (at
most 3 s each); the requests and answers are unchanged. A page that still shows
a banner is loaded again in a fresh context, and the error behind the banner
(the boundary's "Details") and the browser console errors are saved with the
capture (`ui.details`, `errors`) and named in the comment.

## In CI

`.github/workflows/visual-smoke.yaml` runs this tooling on eligible product pull
requests, like the A/B performance smoke, and posts one sticky comment.

**What runs.** `plan.py` reads the changed files (base = the merge commit's first
parent) and picks captures in two tiers:

- *Core set*: the `spec.json` entries marked `"core": true` (Explore logs,
  count, rate, JSON unwrap aggregation, ranked and binary metric graphs,
  Drilldown landing, a service's Logs and Fields), 9 captures at `core_range`
  (1h). They run on product PRs changing runtime Go code or module dependencies.
  Release metadata, docs, CI, tests, charts and evidence-harness-only changes skip
  the visual stack and A/B; their static and unit checks still run. Their montages
  are open in the bot comment when the visual job runs.
- *Detailed set*: entries whose `covers` (conformance registry ids, as in
  `bench/ab/shapes.json`) point at a source file the change touches, at
  `ci_ranges` (15m, 1h, 6h), plus the entries a change to `spec.json` adds or
  edits. The code-to-registry mapping is `bench/ab/selection.py`'s (imported, not
  copied): registry implementation sites, `// conformance:` tags and `covers`
  links, so a new registry item or a moved implementation changes the selection
  with no path list here. The `loki_api_v1_query_range` and `loki_api_v1_query`
  handlers are not followed (every page reads them); every other endpoint
  handler selects the entries that show that endpoint. `scripts/ci/check_conformance.py`
  runs `plan.py --check`: every entry's `covers` must resolve, and a non-core entry
  must reach code. A change that touches no visual behavior runs the core set.
  A capture budget (36 page x range captures) first narrows the detailed entries
  to 1h, then drops the last ones, and the comment says which. AST/planner changes
  must map to targeted scenes through this same registry mapping. Their required
  scenes and declared ranges survive the soft capture budget; an unmapped source
  fails selection rather than substituting only the general control set.

The existing static captures also collect browser main-thread CPU, task time,
sampled JS heap, API request count, encoded API bytes and the time of the first
nonempty API answer. The latter is not chart paint. Settlement includes the
existing quiet period and panel-module wait. Sampling ends when the settlement
wait returns, before draining response readers, inspecting UI or taking screenshots.
Redirects count each observed hop once. The first nonempty observation includes
label, detected-field and query responses. The comment shows these measurements
for up to twelve pairs in a collapsed table, with failure and targeted rows first.
The comparison artifact retains all rows. One
observation is not a p50/p95 distribution; sampled JS heap is not process RSS.
When the base rejects a query and the PR returns the same successful answer as
Loki, the report retains all three measurements and marks base-relative cost and
settlement changes unavailable for the page.
Required AST/planner captures fail on missing runtime/data evidence. They also
fail when a PR exceeds both 25% and an absolute increase of 0.25 s thread CPU,
32 MiB sampled heap, 64 KiB API wire or 0.5 s settlement. Both first-pass and
recapture observations are retained for a resource finding: a warmer exact-window
retry cannot clear a first-pass regression. Canceled/unfinished transfer prefixes
are included in observed wire bytes, with their subcounts in the JSON artifact.
The expected-visual-change label does not waive resource proof.

**Runtime regressions are measured again cold.** A capture measures each build once,
the base first, and settlement moves by a second or two from one page load to the next
(it ends a quiet window after the last answer, so one late answer moves it) while the
requests and their answers stay the same. A capture whose only finding is a base-vs-PR
`runtime regression:` (no data difference, settled, no "No data" panel, error banner or
error answer only the PR shows, not recaptured, not a fix page; the one data difference
allowed is resource answers, the label lists, with the PR equal to Loki on every row Loki
holds except a resource answer the base differs from Loki on in the same words,
`ci_run.resource_answers_differ_only`: on those pages the PR showed about a second
more in the first pass, which loads the base first, and none in cold pairs that alternate
the order, with the same three requests either way) is therefore loaded
again in two more pairs, after the recapture and before the Live tail pass
(`ci_run.repeat_runtime`). Before each pair both proxies' caches are flushed
(`POST /admin/cache/flush`, on the main listener with the
admin token when the stack file gives the proxy one, else on the admin listener: the
response and compatibility caches, memory and disk tiers) and both proxy logs go quiet; the first pair loads the
PR first, the second the base first. Each pair is one Playwright run of that page alone
(one worker, base and PR only, the first pass's settle rule). The rule: per build, the
median of each judged value over the first pass and the two repeats, judged by the same
thresholds as one capture (`compare.runtime_regressions`). A regression the median
shows fails as before; one it does not show is cleared and listed as a warning, "not
reproduced cold". A repeat that is not a clean cold sample (retried, not settled, a
runtime-proof problem, another API request count than the first pass, a refused flush,
a Playwright failure, cut by the time budget) leaves the first-pass finding standing,
and so does a capture past the cap (four per shard) or past the budget (300 s per
shard: at most about five more minutes on a shard, whose limit is 25). Every
observation (first pass, both pairs, the medians) is kept on the row (`runtime_repeat`
in `compare.json`, the raw pairs in the shard's `runtime-repeat.json`) and listed in
the comment's runtime table. What the repeats cannot tell: a cost only the first load
after a proxy start shows, or one in proxy state a flush keeps (translation and
request-text memos), and VictoriaLogs' own caches and the OS page cache are warm for
both builds alike after the first pass. A fix page's `runtime regression vs Loki:` and
the findings of a recaptured capture are not measured again (Loki's results cache
ignores no-cache; a recaptured page's observations are already a second, warmer look).

Preview a selection: `python3 bench/visual/plan.py --base origin/main` or
`--files internal/proxy/ordered_json_metric.go`.

**Stack and capture.** `ci_run.py` brings up the same isolated stack as the manual
run (`stack.py up`: base build from the first parent, PR build from the checked-out
merge commit, Loki and VictoriaLogs seeded once through the generator backfill, ending
at a fixed minute, so base, PR and Loki see the same static window). VictoriaLogs
holds at least 7h. Every shard uses the whole plan's widest range plus an hour
for lookback and fixture rounding when it needs more history. Loki holds 1.5h: 15m and 1h are compared with Loki, 6h is base vs PR only. A
warm-up page load of each kind comes first (a fresh Grafana loads the Drilldown app
slowly), then the static captures and, for the ones whose data differed, a recapture,
then the cold repeats of the captures whose only finding is a runtime regression, then, only when a Live tail entry was selected, the mirrored live generator and the tail
captures (last: the generator writes into the streams the static windows read, and Loki's
index/stats is an estimate from chunk metadata that moves while it writes).
Retries use a fresh capture directory and require all expected sides before replacing a
pair. The first-pass observations stay in the shard artifact.

**Shards.** The workflow runs the capture in parallel jobs: `visual-plan` (the plan, the shard count and the
one seed end), `visual-smoke-shard (N)` (one stack per shard, `ci_run.py --end <seed end> --shard N/K`), and
the fan-in `visual-smoke`, which keeps the required check name (`merge.py`, then `visual_comment.py` and the
gate exactly as before). `shards.py` splits the plan by page, never inside one: the gate reads across the
ranges of a page (a query proven to answer like Loki at a short range excuses it at a range Loki does not
hold), so a page's rows come from one capture run. The count is one shard per 12 captures, at most 8, so a
plan of up to 12 captures (the core set plus a fix proof or two) stays one job: a stack costs about four
minutes before its first capture and a capture about ten seconds, so a shard has to hold enough captures to
pay for its stack. The seed is deterministic given its end (the generator is seeded by it), every shard gets
the same `--end`, and each records the line counts of the seeded window (`meta.json` `seed`); `merge.py` fails
the run when the shards disagree on them, on the commits, or when a shard ran a plan other than its share.
`shards.py --verify` and `merge.py` check that every planned capture ran in exactly one shard; a shard that
left nothing, or died, fails the run like a dead stack does (verdict exit 3, no partial pass). A recapture
(a first-pass difference loaded again more patiently) happens inside the shard that captured the page. The cap
on it (`--max-recapture`, 6: more differences than that are a real change, not a flake, and nothing is loaded
again) is on the whole run, so each shard records its count and keeps the first pass of what it loads again
(`first-pass/`); `merge.py` sums the counts and, when the run is over the cap, uses the first pass and reports
nothing as recaptured, flipped or late, which is what a single job leaves. Locally, `ci_run.py` still runs a whole plan as one job:
`python3 bench/visual/ci_run.py --plan plan.json ...`.

`stack.py up` starts each proxy up to three times: every port of the stack (33xxx) is in the kernel's
ephemeral range, so a proxy can lose its listener port to an outgoing connection of the seed or the builds between the free-port
check and the bind (it logs "proxy listening", then exits 1). The PIDs of the proxies are recorded even when a start fails, so
`down` stops them before the whole bring-up is retried. A shard whose stack still does not come up uploads its `error.json`, fails the
fan-in (verdict exit 3) and is red itself, so "Re-run failed jobs" repeats the shard.

`stack.py up` starts Grafana (image pull, plugin install) and the two proxy builds while the stores come up
and seed, then waits for the pre-installed plugins to be listed before the warm-up: Grafana installs them in the
background after its API answers, which made the first page of a run wait for a download. The phases of the
bring-up are in `meta.json` (`stack_up_phases_s`) and, per shard, in the merged `meta.json` (`shards`).

Grafana runs with `GF_PLUGINS_PREINSTALL_AUTO_UPDATE=false`. Grafana pre-installs its default plugins, the Loki
data source among them, without a version. With auto-update on (Grafana's default), it replaces each of them with the
newest catalog release a few seconds after start. The stock Loki client then changes with each catalog release,
not with the pinned image. The two recorded client-error proofs (registry cases
`profiles/grafana-uppercase-metric-log-volume` and `profiles/grafana-rejected-query-uncaught-error`, read by
`compare.py client_error_evidence`) hold the client's console stack, and the stack names the Loki module version and
its positions. A newer client moves those positions, and then the page error fails the page on main, PR and Loki
alike ("Grafana JavaScript page error"). With auto-update off, the client is the one
the pinned image bundles, and the plugins pinned in `GF_PLUGINS_PREINSTALL` still install at their versions. A
Grafana image bump changes the bundled client, so it re-records both proofs.

**Fix proof.** The regression tiers prove nothing broke elsewhere; a fix proof shows the exact
case a PR fixes. A spec entry lists in `fixes` the registry case ids (`conformance/registry/cases/**`,
the ones with a `gap:` block) whose behaviour its query reproduces. When a PR adds a case file, turns a
case's `gap.status` to `fixed`, or edits an open case with an explicit `fixes` entry (read from git against
the merge base of the base and the head, renames followed), `plan.py` selects every entry that lists the
case at the `ci_ranges` Loki holds, puts it first, marks it
`why: ["fix proof: <case>"]` and never trims or drops it for the capture budget (a registry-only PR also
runs the core set). A fix-only entry is captured at the ci_ranges Loki holds (15m and 1h with the 1.5h Loki seed), since a fix is proven against Loki. At most 18 fix captures run at those ranges; further fix entries narrow to `core_range`
(listed in the comment, never dropped). `visual_comment.py` opens the comment with a "Fix proof" section
per case: the captures with their base | PR | Loki montage and a verdict: **fixed** (PR matches Loki, base
did not), **improved** (closer to Loki, still differs), **still differs**, **regressed**, **not reproduced
on base** (the base already matched Loki, so the capture proves nothing), **base failed** (beyond the
Loki data window: the base answered with an error or a panel error where Loki and the PR both answered
with data and no error; the PR's values there are not compared, so the case should also have a
Loki-compared capture) or **undecided** (no Loki data at that range). The case verdict is the worst problem, else the best proof; a case whose captures are only
not-reproduced is **unproven**. An open case can prove a partial fix while its remaining behaviour stays
open in the registry. **Gate:** a case with entries fails the run unless at least one
Loki-compared capture is fixed or improved, or one capture is base failed (a fix for a failure that only
appears at long ranges, such as a row limit, cannot be compared with Loki's shorter data window in CI).
Any required fix capture that **still differs** or **regresses** fails the case, even if another
capture is fixed; a positive example cannot hide an unfinished scenario. The label `visual-change-expected` does not excuse it; only a
reviewed `visual: none` on the case does. Fix captures that differ base vs PR by design do not count
against `--max-recapture`. An old `plan.json` without `fix_cases` renders as before.

How to add a fix proof: add (or extend) a page in `spec.json` whose query shows the wrong behaviour on
the base, add `"fixes": ["<case id>"]`, and cover registry ids that name code (as for any entry).
`python3 bench/visual/plan.py --check` fails when a case with `status: fixed` and impact `explore-visible`
or `drilldown-visible` is listed by no entry. The page must fail on the base build (check the base proxy's answer for the query first: a form the base
already handles proves nothing and the gate says so). A fix that changes which streams a selector selects also changes the `index/stats` count Explore requests for it; the gate carries that resource difference to the range Loki does not hold when the PR adds nothing new against Loki on it at the shorter ranges (see the Gate section). If Grafana cannot show the case (data the stack cannot
hold, a single-version behaviour, nothing a panel renders), set in the case's gap block
`visual: none` and `visual_reason: '<why>'` (an honest reason; `api-only` and `edge` impacts need nothing).

**A base that cannot answer a page the PR fixes.** When the plan marks a page as the proof of a registry case this
pull request turns to `fixed` (`fix_cases`), and the base build cannot serve that page (an oversize answer the browser
cannot read, or an error answer that is no query rejection), the runtime proof has no usable base to measure
against. `compare.py` then sets aside the problems that are about the main side (`runtime proof: main ...`, and
unreadable bodies that are unreadable only on main) and records them in the row's `base_unusable` and
`base_comparison_note`; the comment shows them as a warning. They are set aside only when the PR side is proven
complete: it settled, no PR body is unreadable, it answered without an error, it shows no difference from Loki that
the base lacks, and no other runtime problem remains (a PR-side problem, a missing Loki reference or a resource
regression is never set aside). The page's own fix proof still decides whether the PR is right. A page of a case that
is not `fixed` gets no allowance.

**A page that does more work on the corrected data.** When the plan registers a case this pull request turns to `fixed`
(`fix_cases`), a page the fix does not target can still receive a corrected resource answer (a longer label list: the
PR lists the names Loki lists where the base listed fewer), and Grafana then settles later on the PR and on Loki than on
the base. `compare.py` (`fix_consequence_runtime`) sets such a first-pass settlement regression against the base aside, and
records it with the case ids in the row's `runtime_explained` and `base_comparison_note`, only when ALL hold: the row's
main-vs-PR differences are resource answers only; the PR equals Loki on the whole row (no difference, no request Loki
lacks); Loki was captured and settled; the PR settles within 10% of Loki's settlement and gets its first API data within one
second of Loki's. A PR slower than Loki, any other data difference (a query answer, a series), no fixed case, no Loki
capture, an error, and a finding of any other kind (browser CPU, heap, wire bytes, a proof gap) stay failures. The fixed
case's own page proof still decides whether the answer is right.

**Loki's index/stats counts every copy of a chunk.** Besides the older rule (bytes and chunk count have no
VictoriaLogs equivalent when streams and entries match), `index/stats` is explained when Loki read the same chunks
from its ingesters and its store: streams equal, and entries and chunks both an exact whole multiple k (k at least 2)
of the proxy's (registry `quality/index-stats-loki-chunk-accounting`, "every copy of a chunk Loki reads is added").
That signature alone would also fit a proxy that undercounts by exactly 1/k, so it needs evidence that Loki moved and
the proxy did not: Loki's own answer to the same request in the first pass of the run (kept in `first-pass/` next to
a recapture) must have equalled the proxy's current streams, entries and chunks. Without that earlier answer, and
for any other difference in streams or entries, including entries that are not a multiple of the proxy's, the
difference stays counted. The proxy's own count is not changed: it still equals Loki's `count_over_time`.

**Gate.** A base-vs-PR data difference is classified against Loki, where Loki holds
data for the range (15m and 1h):

| base vs PR differs, and | result |
|---|---|
| the PR matches Loki, the base did not | pass: "improved (closer to Loki)" |
| the base matched Loki, the PR diverges | fail: "regressed vs Loki" (the label does not excuse it) |
| Loki has no data for the range (6h), and every query that differs is one the same page proved at a shorter range: there the PR changed its answer and now answers like Loki, and the PR diverges from Loki on it at no range Loki holds (the kind of difference does not matter, except that a series-set difference must lose or gain series in the direction the shorter range showed) | pass, "improved", with a note |
| neither matches Loki, or Loki has no data for the range and a difference was not proven at a shorter range | fail, unless the pull request carries the label `visual-change-expected`; then a warning, "expected change" |

A resource request that differs base vs PR (no query id, for example Explore's `/resources/index/stats?query=...`) is carried by the same rule when the page also proved a query and, at every shorter range Loki holds, the same resource (path and query, time parameters ignored) shows up and the PR adds no difference from Loki on it that the base did not have (its differences from Loki are a subset of the base's, or none). A resource that differs from Loki in a new way on the PR at a shorter range, or that does not show up at one of them, is not carried, and neither is a resource on a page with no proven query. Base vs PR at the same range stays exact.

Adding or removing that label re-runs the workflow. Also failing, on the PR side:

- a panel that showed data on the base is empty, or the page shows more "No data"
  panels than the base (and Loki); such a capture is first loaded once more, more
  patiently, like a data difference: a side counts as settled once no request is in
  flight for a few seconds, so a side whose query was still loading then shows a blank
  panel where the side that finished says "No data";
- an error banner (plugin unavailable, failed to load, something went wrong), a panel
  error icon or an error boundary the base does not show;
- any error answer (an error in a result or a non-200 status), even when the base has the
  same one, unless its text contains a substring of `allowed_errors` in `spec.json`
  (empty today);
- the PR side never settled;
- a value difference that was gone on the recapture (differing captures are loaded once
  more, more patiently): the run is not deterministic, and the comment lists it;
- a planned capture is missing, or the run died (exit 3, "did not complete").

Warnings only: a pixel diff above 3% (header and time-picker noise stays below), a Loki
or base side that did not settle, a missing Loki capture for a range Loki holds, a capture
with no data on either side. A first pass that missed only a delayed request warns when
the patient recapture matches. Differences from Loki that the base has too are counted
and never fail; explained (by-design) and history-dependent ones are listed, not counted.
A 200 response whose body Playwright could not read is incomplete capture evidence,
not an empty answer. It warns on the base side; the PR side must settle with readable
responses or the gate fails. Rerun uploads replace the previous attempt's artifacts
before the screenshot publisher and sticky comment read them.

**Capture details.** Matching of requests is by the whole request body without its
volatile fields (datasource uid, request id) so a changed query option is a different
request; answers are compared with their frame schema (field names, types, labels,
interval) and stable meta; duplicate answers pair by content, not arrival order. Before
the warm-up the run waits until Loki answers a range metric query with data (it answers
empty for a couple of minutes on a fresh stack).

**Trust.** Three jobs; only `visual-smoke` runs the pull request's code and dependencies,
with a read-only token. `visual-publish` (`contents: write`) and `visual-comment`
(`pull-requests: write`) are same-repo only and run the scripts of the base commit (a
sparse checkout of `bench/visual`), treating the artifact as untrusted data: `publish.py`
accepts only regular PNG files with plain names within 300 KB (at most 80 published,
no symlinks or directories), and `visual_comment.py` escapes every string that comes from the pull request.
While the base has no `publish.py` or `visual_comment.py` (the pull request that adds them),
nothing is published and the comment is a fixed text; the job summary has the table. A
run cancelled by a newer push never publishes.

**Images.** `publish.py` replaces `pr-<number>/` on the orphan `pr-visuals` branch with
the comment's selected montages as one commit with no parent (the previous tree plus the change),
pushed with `--force-with-lease`, so the branch never keeps history; commits are by the
github-actions identity (CI cannot sign; every push-triggered workflow of the repository
runs for `main` only, and a push with the workflow token starts none).
`visual-smoke-cleanup.yaml` removes the folder when the pull request closes and, weekly,
every folder whose pull request is not open. The comment embeds an image only for a row
that is not clean, for each fix-proof capture, and for one collapsed block with the core montages; clean detailed rows
remain in the full artifact linked in the comment. A fork PR has no write token: the montages are an artifact, the
comment text has no images, and the table is in the job summary.
Baseline runs also keep their full set of montages in the run artifacts. The trusted
base-branch comment renderer selects at most 80 inline images (fix proof first), and
`visual-publish` validates every montage before publishing only those selected images.
When the base has the older renderer without a selection-file option, the write-token
job renders with that base script, stages only its strictly validated inline PNG names,
and passes the staged directory to the base publisher's own file validator. This also
lets the pull request introducing bounded publication show its own CI images.
The full candidate remains an artifact and is not accepted as a new baseline by this step.

**Reproduce a comment locally** (next to another stack: its own project and ports):

```bash
python3 bench/visual/plan.py --base origin/main --out /tmp/vs/plan.json
python3 bench/visual/ci_run.py --base origin/main --plan /tmp/vs/plan.json --out /tmp/vs --project vs --port-offset 1000
python3 bench/visual/visual_comment.py --out /tmp/vs --mode artifact --md /tmp/vs/comment.md   # verdict in /tmp/vs/verdict.json
python3 -m unittest discover -s bench/visual/tests
```

Timing, measured locally on a busy laptop (images pulled, Go cache warm): the core
set of five then-core captures took 6 minutes (stack 2.5, warm-up 2, captures 1, compare and teardown 0.5); a
selection of 35 captures (34 static at two workers, one Live tail) took 4.5 minutes of
static captures, 0.5 of Live tail and the same stack and warm-up, about 11 minutes in
all. On `ubuntu-latest`, add the runner setup (checkout, Go and npm caches, Docker
pulls, about 2-3 minutes): the old five-capture core took about 6-9 minutes and
the then-full detailed selection 13-17 minutes. The nine-capture core has not
yet been timed in CI; the normal job limit remains 30 minutes.

## Large answers

The capture keeps a backend answer up to 32 MiB in the record. Chrome's own buffer for it is larger (256 MiB per
resource, 768 MiB in all) so that an answer above 32 MiB is not evicted before it is read. Such an answer is not kept: the
record holds `body_digest` (SHA-256, byte length, the first 16 KiB and last 4 KiB of the decoded body), read from the
whole body once. `compare.py` takes it as the answer when it is well formed and looks like a successful JSON answer, and
compares base and PR by digest and length; against a retained body (Loki's) it is not compared.

## Pages the pull request fixes

A page whose registry case the pull request turns to fixed is one the base answers wrongly, so the base's time is not a
reference. Its main-relative resource and settlement findings are set aside (and listed in the row's note), and the page
is judged against Loki where Loki was captured (the first 1.5 h): more than twice Loki's settle time and a second over,
or twice its browser thread CPU and half a second over, is a regression. Beyond that history there is no Loki capture in
a visual run; perf A/B seeds Loki for the full range and fails a shape above twice Loki.

