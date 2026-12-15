## Summary

- open a normal pull request, not a draft; while anything is open, start with **Not ready to merge** and the list, and remove it when done (AGENTS.md, "No draft pull requests")
- describe the user-visible and operator-visible change

## Changelog (Required)

- add at least one `- ...` bullet under `## [Unreleased]` in `CHANGELOG.md`
- this text is promoted into the release section and used for GitHub release notes

## Validation

- list checks/tests you ran locally or in CI

## Local proof (Required, filled in before relying on CI)

- date, head SHA, versions and data set of the run on your own isolated stack
- the data this change moves, as tables: metrics scraped with the actions that produced them, or main vs PR vs Loki answers, VictoriaLogs calls, timings and load
- the comparison class and its baselines: a Loki component touched means Loki + base + PR (answers, errors, timing); only the proxy-to-VictoriaLogs side touched means VictoriaLogs + base + PR, with proof that no client-visible answer changes and its status codes, errorTypes and texts checked against Loki like the answers (AGENTS.md, "Compare with the right baselines in every PR")
- screenshots of the panels or Explore/Logs Drilldown scenes that show the change, plus controls (images under `pr-<number>-local/` on `pr-visuals`); release, CI, documentation and test-only PRs show their local check results instead
- what was not verified, and later commits the run does not cover

## Docs (Required)

- the README and `docs/` pages this change affects (compatibility coverage, performance, query plan, configuration, observability), updated in this PR, or why none are
- a new or changed working convention added to `AGENTS.md`

## Registry (Required)

- the registry rows this PR adds or changes, verbatim (new rows `pending: true`), and the tests wired to them
- with `Closes #N`: the case naming issue #N (`note: 'Reported in issue #N. ...'`, `fixed_by: "#<this PR>"`) with the issue's exact request, the CI-run test comparing with Loki wired to it and proof that a new test fails with the fix reverted, plus the `bench/ab/shapes.json` shape covering it for a latency issue (AGENTS.md, "A fixed issue stays a conformance case")

## Optimization reuse

- [ ] For optimizations, confirm the upstream, competitor and literature review, independent implementation and Apache-2.0 compatibility review. Flag research gaps and exclude unresolved material.

- [ ] For optimization or routing changes, name the existing mechanism and link the registry entries, callers, cases and tests. List other consumers checked and explain exclusions or separate code. Otherwise state why this does not apply.
- [ ] Show the measured benefit and cost on affected shapes and a control, including misses, fallback, adverse distributions and unresolved evidence. Separate route eligibility from actual execution.

## Performance (Required)

- base vs PR on the same machine (`benchstat`, ≥ 6 runs; machine and `GOMAXPROCS`): CPU `ns/op`, memory `B/op` and `allocs/op`, latency per request or p50/p95
- the change and why; for a refactor or code no handler calls yet, its own cost and why the request path does not change
- the committed benchmarks that measure it
- no regression against base, including the work asked of VictoriaLogs; a touched component as slow as Loki or slower is brought to Loki's speed or better in this PR, or the numbers show why not

## Log changes (when the PR changes a log line, key or level)

- a table of every log change: change, default changes (yes or no), proof, the flag that restores the old output
- the `docs/logging.md` rows added or changed; a test; the CHANGELOG entry (see "Logging rules" in `AGENTS.md`)

## Runtime API and Grafana proof (Required for AST/planner changes)

- [ ] Link the current-head registry-selected API A/B and native Explore/Logs Drilldown artifacts, main versus PR versus Loki, with targeted query/scene IDs and general regression controls.
- [ ] List the relevant ranges and steps, including affected 12h–48h cases; when Loki cannot answer the whole request, link exact smaller-window oracle/golden comparisons of the complete evaluation grid and the smaller whole-request checks.
- [ ] Show API latency/bytes/CPU/observed RAM and scoped VL/cache work, plus Grafana settlement time, browser thread work, sampled JS heap and network bytes. Name cold/repeat/refresh states and unavailable measurements.
- [ ] Confirm complete data and expected errors; distinguish first useful output from finished rendering. Missing/truncated results, failed references and incomplete captures do not count as a speedup or passing parity.
- [ ] State the actual user-facing gain and remaining regressions or gaps. Code-only/microbenchmark gains are insufficient; see AGENTS.md.

## Error answers (Required for product changes)

- the error rows this PR adds or changes (status, errorType, text), base vs PR vs Loki (recorded answer or live), and the wrapper variants checked (`sort`, `topk`, `label_replace`, binary operations, nested aggregations, `offset`)
- runtime errors included (parser pipeline errors, unwrap conversion, limits), decided from the parsed query, not a text shape
- no row where Loki answers and the PR answers differently (status, errorType, text, content type, data), including the raw-row route, the regexp twin of a filter, the small-limit e2e variants and adversarial data. "Same as the base" is not an answer: a kept difference needs the owner's decision under "Not covered here" and under "Not ready to merge".
- "no error answer changes" with the test or replay that shows it, when that is the case

## Security review (Required)

- surface touched: query text, parameters, headers, tenant scope, cache keys, peer or admin routes, dependencies
- what was checked (resource bounds on crafted input, isolation, injection, error bodies, logs, concurrency) and the tests or fuzz targets that pin it
- findings and how they were handled, or "no security-relevant surface" with the reason
- report a vulnerability privately as described in `SECURITY.md`, never here

## Cache reuse (every PR that adds or changes a VictoriaLogs read, a proxy-evaluated step or a response path)

- [ ] Per layer (Loki-facing, VictoriaLogs-facing, proxy's own work): repeat = 0 VictoriaLogs calls and no recomputation, refresh = only new buckets, a shape sharing the read reuses it (tests named)
- [ ] Performance per query structure touched (Loki shapes and the VictoriaLogs queries they send): hits/lookups, VictoriaLogs calls and bytes, proxy CPU/allocs, latency for cold / repeat / refresh (or not applicable, with the reason)

## Cache efficiency evidence (Cache behavior changes)

- [ ] Add a **main versus PR** matrix with measured commit SHAs, workload/config,
  node/RF/Tier0 settings and links to reproducible results.
- [ ] Show parity/errors, p50/p95, scoped proxy CPU, allocation/retained RAM/RSS,
  disk occupancy/encoded traffic/evictions, VL requests/ranges/bytes and peers.
- [ ] Separate Loki-layer, VL-layer and reference Loki cache observations;
  give hits/lookups and bypasses rather than an unexplained hit percentage.
- [ ] Cover relevant cold/repeat/shift/refresh/restart/peer-loss/pressure states;
  name untested states, costs, regressions and unchanged cases explicitly.
- [ ] Distinguish logical bytes/file size from physical IOPS, and measured
  request work from background/priming. Mark unavailable measurements explicitly.
- [ ] Explain freshness/isolation/invalidation and resource-bound implications,
  or state why this section is not applicable. See AGENTS.md for the full rule.

## Visual evidence (Product changes)

Release, CI, documentation, test-only, chart-only and harness-only PRs skip Visual
smoke and performance A/B. State the scope and list their relevant checks instead.

- [ ] Link the current-head **Visual smoke** CI comment, with the measured base and PR SHAs.
- [ ] Map every Grafana-visible behavior change to its targeted scene/query and inline `main | PR | Loki` screenshot. Generic regression screenshots alone do not prove the change.
- [ ] Confirm that all targeted proof scenes and the fixed general regression graphs/pages ran and that CI published their images directly in the comment.
- [ ] For product behavior without a Grafana-visible effect, explain why and link the exact API/test evidence; eligible product PRs retain the general regression controls.
- [ ] After the final push or rebase, verify the current images and data/error comparisons; mark older evidence as historical.
