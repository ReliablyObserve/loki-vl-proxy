---
sidebar_label: Loki API Compatibility
description: Which Loki API endpoints, query types, and LogQL features are supported, partially supported, or intentionally unsupported.
# CommonMark supports the generated HTML comment markers.
mdx:
  format: md
---

# Loki Compatibility

This track measures how closely the proxy behaves like Loki on Loki-facing APIs and LogQL behavior.

## Scope

<!-- api-status:start -->
The proxy serves Loki's read API; write endpoints such as push are not supported (ingest goes to VictoriaLogs directly). Optional deletion management is outside read API scores: its opt-in handler runs Loki's create and cancel as VictoriaLogs delete tasks, and answers Loki's 500 for the list and for queries a VictoriaLogs filter cannot select. The alerting-rules read API remains in scope, including `/api/prom/rules*` for vmalert. The deprecated read aliases `/api/prom/label`, `/api/prom/label/{name}/values`, `/api/prom/query`, `/api/prom/series` and `/api/prom/tail` are unsupported and excluded from totals, gaps and compatibility scores (owner 2026-10-31); use the corresponding `/loki/api/v1` routes. No other write endpoint is planned.

| Read API signal | Registry evidence |
|---|---|
| Routed endpoints | 25/27 |
| Endpoints with Loki differential tests | 19/27 |
| Endpoints declared `proven` | 12/27 |

Routing, linked tests and declared proof are different signals; none means
every LogQL shape or every backend version is compatible. See the
[coverage map](compatibility-coverage.md) and [ranked differences](https://github.com/ReliablyObserve/loki-vl-proxy/blob/main/conformance/reports/parity-gaps.md).

Read routes without an implementation:

| Route | Current scope |
|---|---|
| `/loki/api/v1/cache/generation_numbers` | Not implemented |
| `/loki/api/v1/index/shards` | Optional planner gap; low priority, counted in scores |

`index/shards` is not required by the pinned Grafana/Drilldown request paths
or by proxy peer-cache lookup.

`cache/generation_numbers` is not implemented; manual cache flush and
eviction do not provide a distributed deletion generation.

**Alerting is not finished.** The proxy does not evaluate alerting or recording rules and
does not implement Loki's ruler API. What ships today is a read bridge: the rules routes
(`/loki/api/v1/rules`, `/api/prom/rules`, `/prometheus/api/v1/rules`, with namespace and
group lookups) and the alerts routes pass reads through to a vmalert configured with
`-ruler-backend` / `-alerts-backend`, and vmalert evaluates its own rules against
VictoriaLogs. Everything beyond that bridge (Loki-compatible rule evaluation, rule writes and
full ruler parity) is planned work, not shipped.
<!-- api-status:end -->

- `/labels`, `/label/<name>/values`, `/series`, `/query`, `/query_range`
- LogQL parser, filter, metric, and OTel label compatibility
- Synthetic compatibility labels the proxy must expose to Loki clients, such as `service_name`
- Manifest-driven query semantics parity against real Loki in [query-semantics-matrix.json](../test/e2e-compat/query-semantics-matrix.json)
- Tracked operation inventory in [query-semantics-operations.json](../test/e2e-compat/query-semantics-operations.json)
- Parser/filter/function/aggregation paths at depths 1–3 for JSON, logfmt, regexp and pattern, linked to live Loki comparisons and parser registry entries; retained parser-error captures supplement the JSON error/nesting paths

## CI And Score

- Workflow: `compat-loki.yaml`
- Score test: `TestLokiTrackScore`
- Required PR gate: `loki-pinned`, which runs the `TestQuerySemantics*` inventory + matrix suite
- Runtime matrix: real Loki images
- Support window: current Loki minor family plus one minor family behind

The Loki matrix is a moving window. When a new Loki minor becomes current, the matrix advances to that family and the immediately previous minor family. Older minors drop out of support.

## Version Matrix

| Loki version | Coverage path | Version-specific focus |
|---|---|---|
| `3.7.10` | PR and main CI pinned runtime | Primary supported reference; a Logs Drilldown metric query over `max_query_series` returns exactly that many labelled series with the partial-result warning (3.7.9 added a series without labels for every further new series, grafana/loki#26433) |
| `3.7.9` | Scheduled and manual matrix | Previous pinned reference; a sharded log query returns `limit` entries when more match (3.7.7 could return fewer: its stream accumulator dropped entries while it still had room, grafana/loki#24703) |
| `3.7.7`–`3.7.8` | Scheduled and manual matrix | Previous pinned reference (`3.7.7`); merged `detected_labels` keep the HyperLogLog `sketch` (multi-tenant `detected_labels` no longer fails with `too short binary`) |
| `3.7.2`–`3.7.6` | Scheduled and manual matrix | Patch releases of the current family |
| `3.7.1` | Scheduled and manual matrix | Previous pinned reference; LogQL validation error format, logfmt type inference, bare `\| unwrap` drop, metric label pollution, nested JSON field exclusion |
| `3.7.0` | Scheduled and manual matrix | `detected_level` metric grouping, OTel label parity |
| `3.6.11`–`3.6.19` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.10` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.9` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.8` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.7` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.6` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.5` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.4` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.3` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.2` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.1` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |
| `3.6.0` | Scheduled and manual matrix | Range query matrix shape, detected fields stability |

## Proxy Behavior Parity — Release Notes

### v1.16.0 — LogQL Syntax Validation

The proxy now validates LogQL before attempting translation and returns HTTP 400 with a plain-text `parse error` body matching Loki's exact error format. Before this release, invalid queries returned HTTP 200 or an opaque proxy error instead.

Shapes that now return HTTP 400:

| Shape | Example |
|---|---|
| Binary operation on log/pipeline expressions | `{app="x"} == {app="y"}`, `count_over_time({app="x"}[5m]) + {app="y"}` |
| Malformed stream selector | `{app=}`, unclosed `{app="x"` |
| Empty query or missing stream selector | bare `| json` with no stream-selector prefix |

The `-patterns-enabled` flag defaults to `true` and controls whether pattern-match line filters (`|>` / `!>`) are accepted.

### v1.17.0 — detected_fields Type Inference

Logfmt fields now report `type=int` or `type=float` for numeric values instead of always reporting `type=string`. For example, `status=400` is inferred as `int` and `latency_ms=300` as `int`. This matters because Grafana's Drilldown plugin filters unwrap field candidates by `type=int` or `type=float`; logfmt numeric fields were invisible in the unwrap dropdown before this fix.

### v1.17.0 — Bare `| unwrap` Silent Drop

A bare `| unwrap` with no field name (emitted by the Grafana query builder while a user is actively selecting a field) is now silently stripped from the pipeline instead of producing a VictoriaLogs parse error. This is an intermediate query state that Loki itself handles gracefully.

### v1.17.1 — Metric Label Pollution Fix

When `detected_level` is synthesized from the `level` label in metric aggregation results (for example `sum by (detected_level)`), the raw `level` label is now removed from the result series. Before this fix `sum by (detected_level)` returned a series with both `detected_level` and `level` set to `"error"`; after it returns only `detected_level="error"`, matching Loki's output.

### v1.17.1 — Nested JSON Objects Excluded From detected_fields

Nested JSON objects (for example a field whose value is itself a JSON object such as `service.name = "api-gateway"` encoded as an object) are now skipped during the detected_fields body scan. Before this fix these appeared as filterable fields with a raw JSON string as their value, which broke the Grafana Drilldown field breakdown panel.

### v1.20.0 — detected_level Inference and Bare Label Matchers

`detected_level` is now synthesised from JSON/logfmt `level`, `severity`, and `lvl` field variants, matching Loki's level inference rules. Bare label matchers (e.g. `{app="api"}` without a filter pipeline) now preserve the stream label set exactly as Loki does.

### v1.21.x — label_replace, label_join, group, Stream Ordering

`label_replace()` and `label_join()` metric transformations and the `group()` aggregation now produce output that matches Loki's label semantics. Stream result ordering for log queries is aligned with Loki's timestamp-descending default.

`count_values()` is not LogQL (Loki v3.7.7 has no such aggregation); it returns Loki's parse error, HTTP 400 *"parse error at line 1, col 1: syntax error: unexpected IDENTIFIER"* at the position of the name.

### v1.29.x — __error__ Opt-In and Cold Storage Routing

The `__error__` / `| drop __error__` mechanism for opting parser-stage metric queries into the VL native stats fast path is now precisely gated: only queries where `| drop __error__` is the sole post-parser stage qualify, preventing false positives from queries that mention `__error__` in label values.

### v1.30.0 — detected_fields Hybrid OTel/Non-OTel

`service_name` alias now appears correctly in `detected_fields` for hybrid datasets that mix OTel `service.name` stream labels with pre-normalised `service_name` labels. The previous guard blocked the alias whenever any entry carried a literal `service_name` stream key.

### v1.31.0 — Bare Parser-Stage Metric Label Scoping

`rate(| json)` and similar bare parser-stage metrics no longer include parsed JSON field names (e.g. `path`, `method`, `status`) as metric series labels. Only stream labels appear in the output, matching Loki's behaviour where parsed fields become metric dimensions only when explicitly named in an outer `by (...)` aggregation.

### v1.31.2 — Parser-Stage Guard Removed From stats Fast Path

`rate`, `bytes_rate`, `count_over_time`, and `bytes_over_time` queries containing `| json` or `| logfmt` parser stages now use VL native `stats_query_range` for tumbling windows (`range == step`). These queries were previously forced onto the raw log-fetch slow path regardless of window type.

### v1.36.x — drop Matcher Semantics, Structured Metadata Classification

`| drop field=value` (matcher form) now correctly implements conditional semantics: VL `| delete` is issued for the field, and the proxy post-processes each log entry to restore the field value when it does not match the predicate. Previously the value predicate was ignored and the field was always removed.

`structuredMetadata` vs `parsedFields` classification in push/detected_fields paths is now correct: the proxy compares candidate field names against `_msg` JSON content to determine whether a field originates from structured metadata or was parsed from the log body.

The `-emit-structured-metadata` flag (default: `true`) controls whether log entries are returned as Loki 3-tuples `[timestamp, line, {metadata}]` or 2-tuples `[timestamp, line]`. Grafana Loki datasource requires 3-tuple format; only disable if your client cannot handle structured metadata.

Default `label-style` is now `underscores` and `metadata-field-mode` is now `translated`.

### v1.68.0 — Populated-Window Corrections

The exhaustive parity helper previously sent millisecond integers that Loki interprets as nanoseconds, so earlier pass counts did not compare populated data. The corrected results, fixes and remaining limits are recorded in [Real-window compatibility findings](real-window-compatibility-gaps.md); they do not establish full LogQL parity.

- Implicit many-to-one vector matching (several series matching one series without `group_left`/`group_right`) is rejected with HTTP 500 and Loki's `multiple matches for labels` error, checked independently at each timestamp.
- Invalid `ip()` line-filter arguments and operators other than `|=`/`!=`, and an invalid pattern in a label filter stage that is one `ip()` comparison, return Loki's parse errors and text. IPv4 `ip()` line filters keep exactly Loki's lines.
- A pattern line filter with two captures in a row or a named capture returns Loki's 400 and text.
- An invalid line filter's error quotes the run of line filters Loki builds together and names the filter Loki names; a label filter, drop or keep regexp Loki cannot parse returns Loki's 400.
- A `|=` or `!=` line filter whose text is not UTF-8 answers like Loki (no line, every line); error texts that quote such bytes write U+FFFD per byte, as Loki does.
- A log query's `| keep` keeps a label listed bare or matched by one of the stage's matchers on that name and removes every other one, stream labels included; keep stages apply one after the other, a parser after a stage reads its own labels, and a later stage does not read a value the keep removed, and a metric query's series are the labels the stages leave (`semantics/keep-names-and-matchers`), matchers on `detected_level` and `service_name` included (`semantics/keep-derived-label-matcher-metric-series`). Open: a range function over an unwrapped label behind a keep matcher, a `detected_level` keep matcher behind a parser, and a metric over a drop matcher (`semantics/keep-matcher-unwrap-series`, `semantics/keep-derived-matcher-behind-parser`, `semantics/drop-matcher-metric-series`).
- A stage after a `| drop` reads a removed value as missing, as in Loki (`semantics/drop-matcher-later-stage-reads-dropped-value`); the shapes still open are in `semantics/drop-read-remaining-shapes`. Live tail applies drop and keep stages as a query does (`semantics/tail-ignores-drop-keep`).
- Every label filter of a query applies where it stands (`| a="1" | a="2"` keeps no line); an IPv4 `ip()` label filter reads an address inside other text as Loki does (IPv6 stays a subset, see [Known issues](KNOWN_ISSUES.md)).
- `unwrap duration(...)` and `unwrap bytes(...)` on the bare parser metric path convert unit strings such as `15ms` and `1024B`; previously every sample was dropped and no series was returned.
- Grouped `quantile_over_time` keeps its grouping, binary operators preserve precedence and `bool` semantics, and vector-vector operands are joined on a step-aligned grid.
- Scalar timestamps are encoded in seconds and sample values use Loki's fixed-point rendering.

## Edge Cases Covered

- JSON and logfmt parser chains followed by field filters
- `detected_level` grouped metric queries used by Grafana log volume panels
- OTel dotted and underscore label parity through the underscore proxy
- Series and label-value parity for labels synthesized by the proxy
- parser-stage range metrics where labelset parity must match Loki under compatibility execution
- `rate_counter(... | unwrap ...)` reset-aware semantics and error-class parity
- logfmt numeric field type inference for unwrap dropdown visibility (v1.17.0)
- bare `| unwrap` intermediate-state handling (v1.17.0)
- metric label pollution when synthesizing `detected_level` (v1.17.1)
- nested JSON object exclusion from detected_fields body scan (v1.17.1)
- `label_replace`/`label_join`/`group` metric transformation parity (v1.21.x)
- `service_name` alias in detected_fields for hybrid OTel/non-OTel datasets (v1.30.0)
- bare parser-stage metric label scoping (v1.31.0)
- parser-stage tumbling-window fast path via VL native stats (v1.31.2)
- `| drop field=value` matcher-form conditional semantics via proxy post-processing (v1.36.1)
- structuredMetadata vs parsedFields classification fix using `_msg` JSON content comparison (v1.36.0)
- implicit many-to-one binary matching rejection and bare-parser `unwrap duration()`/`bytes()` conversion (v1.68.0)
- a `sum`, `count`, `max` or `min without (...)` over a count, byte sum or rate at a range equal to the step, where stored
  streams differ only in the `service_name` the proxy derives from `app`: one series per label set, as Loki answers
  (`semantics/without-pushdown-derived-label-merge`); an `avg without` and a `without` under further levels stay open
  (`semantics/without-pushdown-derived-label-nested`)

## Query Families In The Loki Semantics Matrix

The Loki semantics matrix focuses on query combinations where the proxy should match Loki as closely as possible on:

- HTTP status
- payload `status`
- `errorType`
- `resultType`
- line-count parity for log streams
- series-count parity for vectors and matrices
- exact metric-label-set parity for label-sensitive metric families such as bare parser metrics

The tracked operation inventory in [query-semantics-operations.json](../test/e2e-compat/query-semantics-operations.json) is machine-checked in CI. Every matrix case must belong to at least one inventory operation, and every inventory operation must reference live matrix cases.

Covered valid families:

| Family | Representative cases |
|---|---|
| Stream selectors | exact match, multi-label match, regex, negative match |
| Line filters | `|=`, `!=`, `|~`, `!~`, chained filter pipelines, negative-regex exclusions |
| Parser pipelines | `json`, `logfmt`, `regexp`, `pattern`, parser plus exact/regex/numeric field filter, `label_format` |
| Metric range queries | `count_over_time`, `rate`, `bytes_over_time`, `bytes_rate`, `absent_over_time`, grouped range aggregations, parser-inside-range filters, bare unwrap range functions |
| Aggregations | `sum by(...)`, `without(...)`, `topk(...)`, `bottomk(...)`, `sort(...)`, `sort_desc(...)` |
| Binary operations | scalar comparisons/math, `bool` comparisons, and vector-to-vector operations such as `/`, `and`, `or`, and `unless` over valid metric expressions |

Detailed operation inventory:

| Category | Operations currently enforced in CI |
|---|---|
| Selectors | exact selectors, multi-label regex selectors, negative-regex selectors |
| Line filters | `|=`, `!=`, `|~`, `!~`, mixed chained filters |
| Parsers | `json`, `logfmt`, `regexp`, `pattern` plus parsed/extracted field filters |
| Formatting | `line_format`, `label_format`, `keep`, `drop` |
| Metric functions | `count_over_time`, `rate`, `bytes_over_time`, `bytes_rate`, `absent_over_time`, `sum/avg/max/min/first/last/stddev/stdvar_over_time` with `unwrap`, `quantile_over_time` with `unwrap` |
| Aggregations | `sum by(...)`, `sum without(...)`, `topk`, `bottomk`, `sort`, `sort_desc` |
| Binary operators | scalar math/comparison, scalar `bool` comparison, vector arithmetic, `on(...)`, `group_left(...)`, logical `and`, `or`, `unless` |
| Invalid shapes | log-query aggregation misuse, missing metric range, malformed selector/parser syntax, invalid log-query binary ops; all now return HTTP 400 with Loki-matching `parse error` text |

Explicit invalid families:

| Family | Representative cases |
|---|---|
| Metric aggregation over a log query | `sum by(job) ({selector})` |
| Post-aggregation over a log query | `topk(2, {selector})`, `sort({selector})` |
| Missing range on a metric function | `rate({selector})` |
| Malformed selector / syntax | broken braces (`{app=}`), unclosed selector (`{app="x"`), parser syntax errors |
| Invalid binary shape | log-query to scalar/vector binary expressions (`{app="x"} == {app="y"}`, `count_over_time(...) + {selector}`) |

These are intentionally called out because they are easy to regress while changing translation, shaping, or query planning.

## Other compatibility suites

These cases have dedicated core, Drilldown or proxy-contract tests rather than
being part of the LogQL query-semantics matrix:

- synthetic `service_name` recovery when the backend only has structured metadata
- Drilldown helper endpoints like detected labels, detected fields, field values, volume, and patterns
- stale-on-error helper behavior under VictoriaLogs failures

Loki remains the API and response reference for the Drilldown endpoints.
Proxy-specific recovery behavior and intentional differences are described in
[Known Issues](KNOWN_ISSUES.md); they do not establish full endpoint parity.

## Parity Rule

Valid Loki behavior is not an allowed exclusion category.

If a query shape works in real Loki and the proxy does not match it, that is treated as a parity bug and should be fixed or tracked with an explicit regression case. The bare parser-metric and bare `unwrap` metric shapes now live inside the required matrix for that reason.

## Detailed Edge Cases Now Gated

The required matrix is intentionally not limited to happy-path selectors. It now includes:

- parser-derived metric labelsets, not just result counts
- bare `unwrap` range functions where Loki keeps parsed labels but not the unwrap target field itself
- `pattern` parser extraction semantics
- set-style binary operators such as `or` and `unless`
- `bool` comparison semantics on metric expressions
- parser-stage metric compatibility path selection for `query` and `query_range` when backend stats semantics diverge
- `rate_counter` parity for parser and non-parser query forms
- metric aggregations that do not group by service labels must not receive synthetic `service_name="unknown_service"` in query/query_range responses
- invalid log/metric shape rejections that must fail with the same class of error as Loki
- `offset` modifier -- time-shifting parity (fully implemented since v1.32.0)
- `unpack` parser -- translates to `unpack_json`, e2e parity tested. A `sum` with no clause or an empty `by ()` of a `count_over_time` or a `rate` over it, with only drops after it (and keeps, for a count), sends no unpack, also under a binary operation, `label_replace` or a ranking (Loki parses no line for it; same answers). `unpack_json` promotes every key of every JSON line and keeps the packed line, where Loki promotes the string keys of a line holding a string `_entry` and replaces the line with it: a stage that reads the labels or the line after `| unpack` can differ. A count or rate over a line that is not a JSON object fails with Loki's `JSONParserErr`. `bytes_over_time`/`bytes_rate` over it (bare or under `sum by`) count the `_entry` Loki replaces the line with, and a line filter or `__error__=""` after it reads the replaced line, from one VictoriaLogs stats read plus raw rows only for the buckets holding lines it cannot classify; a packed line VictoriaLogs stored as fields (a default Loki push) is a documented limit: push with `disable_message_parsing=1`
- `json` and `logfmt` parsers under a `sum` with no clause or an empty `by ()` of a `count_over_time` or a `rate`, with only line filters before the first parser and only bare parsers, drops (and keeps, for a count) after it: no parser pipe and no parser probe, also under a binary operation, `label_replace` or a ranking (Loki runs no parser for such a sum; same answers, `TestParserSumMatchesLoki` against Loki's engine and VictoriaLogs v1.49.0 and v1.54.0)
- `unwrap duration()` / `unwrap bytes()` conversion modifiers -- proxy-side conversion parity
- `label_replace()` -- proxy-side post-processing implementation, parity tested
- `json` and `logfmt` parsers together under a `sum by` of stream labels (`count_over_time`, `rate`, `bytes_over_time`, `bytes_rate`) with only line filters before the first parser: counted by VictoriaLogs stats with no parser, as Loki writes a parsed key named like a stream label as `<name>_extracted`; served only when every series holds the labels and one-row checks find no line whose stream lacks them or whose stored level field differs from the stream label, and, when `__error__` is not dropped after the last parser, no line that is not a JSON object Loki's parser accepts (Loki's 400 otherwise); every other answer is evaluated with both parsers as before (`TestStreamGroupedParsersMatchLoki` against Loki's engine and VictoriaLogs v1.49.0 and v1.54.0)
- `|>` / `!>` pattern match line filter -- Loki 3.7+ support, parity tested
- a stored `level` beside a JSON line that holds a `level` key -- structured metadata (shown, and filtered by `| level="…"`) when the row stores other fields that are no keys of its line, as a pipeline writing a record's attributes beside the line stores them; hidden when every stored field is a key of the line (the level was copied from the line, which Loki holds alone)

When a new LogQL family is implemented or fixed in the proxy, the expectation is to add:

1. a runtime matrix case in `query-semantics-matrix.json`
2. an inventory entry in `query-semantics-operations.json`
3. a local or unit regression if the fix needed proxy-side translation or shaping changes
