---
sidebar_label: Configuration Reference
description: All loki-vl-proxy flags, environment variables, and Helm values. Covers cache, circuit breaker, multi-tenancy, label translation, and OTel.
---

# Configuration

All flags follow VictoriaMetrics naming conventions (`-flagName=value`).

## Generated reference

Three pages are generated from the flags the binary declares and the limits registry in `internal/config`, so they cannot drift from the code (`go run ./cmd/configdoc` regenerates them, and a test fails when they differ):

- [Configuration reference](reference/configuration-reference.md) — every flag with its type, default, Helm value and description, grouped by category.
- [Limits registry](reference/limits-registry.md) — every bound on work: what it bounds, the error returned when it is hit, its metric and alert, whether a tenant can override it, Loki parity, and how to size it up or down. Includes worked examples for a small and a large deployment.
- [Errors and alerts index](reference/errors-and-alerts.md) — from an error message or a firing alert back to the limit that produced it.

The same run writes `conformance/registry/generated/proxy/limits.json`, the machine-readable export the conformance registry reads, so the inventory of limits is generated from the flags rather than kept as a second hand-written list.

The sections below stay hand-written: they explain how the pieces fit together.

## Server

| Flag | Env | Default | Description |
|---|---|---|---|
| `-listen` | `LISTEN_ADDR` | `:3100` | Listen address |
| `-backend` | `VL_BACKEND_URL` | `http://localhost:9428` | VictoriaLogs backend URL |
| `-proc-root` | `PROC_ROOT` | `/proc` | Proc filesystem root used for CPU/memory/disk/network/PSI metrics (`/proc` for container scope, `/host/proc` for host scope) |
| `-host-proc-root` | `HOST_PROC_ROOT` | `/proc` | Separate proc filesystem root used for host-scope reads (`stat`, `meminfo`, `pressure/{cpu,memory,io}`). Set to `/host/proc` when the chart mounts the five individual host `/proc` files at that path; keeps self-scope reads on `/proc` while host-scope reads pull from the dedicated mount. Falls back to `-proc-root` when unset. |
| `-backend-version-strict` | — | `false` | Promote the existing soft backend version check to a hard startup failure. When `true`, a `/health` failure, non-`2xx` response, or sub-minimum semver causes the proxy to exit during startup instead of logging a warning. Mirrors the upstream `vmselect` strict-version pattern. |
| `-metadata-default-lookback` | — | `12h` | Default lookback bound applied to `/labels`, `/label/{name}/values`, and `/series` when the client omits both `start` and `end`. Bounds the backend time window so an unbounded Grafana label-discovery query cannot fan out across all retention. `0` disables (prior unbounded behavior). |
| `-ruler-backend` | `RULER_BACKEND_URL` | — | Optional rules backend for legacy Loki YAML rules routes and Prometheus-style `/prometheus/api/v1/rules` passthrough |
| `-alerts-backend` | `ALERTS_BACKEND_URL` | — | Optional alerts backend for Loki and Prometheus-style alerts endpoints (defaults to `-ruler-backend`). With `-tenant-label`, rules and alerts are shown to an org only when their `labels` carry `<tenant-label>=<org>`; see [Label-based tenant routing](operations.md#multi-tenancy) |
| `-log-level` | — | `info` | Log level: debug, info, warn, error |
| `-tls-cert-file` | — | — | TLS certificate file for HTTPS |
| `-tls-key-file` | — | — | TLS key file for HTTPS |
| `-tls-client-ca-file` | — | — | CA file for verifying HTTPS client certificates |
| `-tls-require-client-cert` | — | `false` | Require and verify HTTPS client certificates |
| `-log-request-sample-rate` | — | `0` | Static sampling for successful (`2xx`) access logs: `0` or `1` logs every request, `N>1` logs 1 in every N requests; `4xx`/`5xx` are always logged. The proxy always runs adaptive sampling (`-log-rate-threshold`, `-log-stats-interval`), which takes precedence; this static rate is only a fallback when the adaptive sampler is not initialized. |
| `-log-buffered` | — | `true` | Write logs in the background to avoid slowing down requests under high load |
| `-log-stats-interval` | — | `10s` | How often to print a request statistics summary (total, errors, latency, cache rate) |
| `-log-rate-threshold` | — | `10` | When traffic exceeds this rate (req/s), replace per-request logs with periodic summaries. Errors are always logged. |
| `-cache-disabled` | — | `false` | Disable the in-memory L1 cache entirely (useful for benchmarking raw translation overhead) |

## Label Translation

See [Translation Modes Guide](translation-modes.md) for mode-selection profiles and exact underscore vs dotted exposure behavior across labels, field APIs, and structured metadata.

| Flag | Env | Default | Description |
|---|---|---|---|
| `-label-style` | — | `underscores` | `passthrough` or `underscores` |
| `-metadata-field-mode` | — | `translated` | `native`, `translated`, or `hybrid` for `detected_fields` and structured metadata exposure |
| `-translate-otel-attributes` | `TRANSLATE_OTEL_ATTRIBUTES` | `true` | Translate known OTel semantic-convention labels from underscore to dotted form in upstream queries; set `false` to preserve client label names (for example when VictoriaLogs stores underscore names) |
| `-json-line-fields-as-line-keys` | — | `false` | Read every stored field of a row whose `_msg` is VictoriaLogs' missing-message placeholder (its `-defaultMsgValue`, or `-backend-default-msg-value`) as a key of the row's JSON line: a JSON line pushed to VictoriaLogs' Loki push route without `disable_message_parsing=1`. The fields are then no labels until `\| json` reads them, `\| logfmt` reads none of them, and a query whose every log selector reads a label no stage can give such a line (an unwrap, or a label filter an empty value fails, after `\| logfmt` or without a parser) leaves those rows out with one `extra_filters` filter on the stored `_msg`. VictoriaLogs stores structured metadata pushed beside such a line among its keys, so the flag hides it, and it hides the fields of every other row VictoriaLogs stored without a message too (jsonline rows and OpenTelemetry map bodies without one, attributes included): leave it off when such rows carry structured metadata or attributes. It acts in the Loki-compatible profile only (the default `-label-style` and `-metadata-field-mode`) and needs a non-empty VictoriaLogs `-defaultMsgValue`. The supported setup is to push with `disable_message_parsing=1`, which keeps the line and needs no flag. See [KNOWN_ISSUES](KNOWN_ISSUES.md) for what still differs |
| `-backend-default-msg-value` | — | — | VictoriaLogs `-defaultMsgValue` when it is customized. The proxy returns `_msg` as the log line; rows whose `_msg` is empty, starts with VictoriaLogs' default `missing _msg field` text, or equals this value stored no line (for example a Loki push of a JSON line), so the proxy rebuilds the line as a JSON object of the row's non-stream fields. See [Logging for compatibility](logging-for-compatibility.md#how-the-proxy-returns-lines) for the limits |
| `-emit-structured-metadata` | — | `true` | Enable Loki `categorize-labels` response encoding: requests with `X-Loki-Response-Encoding-Flags: categorize-labels` emit 3-tuples `[timestamp, line, metadata]`, while default/no-flag requests stay canonical 2-tuples |
| `-logql-dotted-names` | — | `auto` | `auto`, `reject` or `accept`: dotted names in LogQL (`k8s.pod.name` in a matcher, label filter, `by`/`without` list, `keep`/`drop`, `label_format`, parser parameters, `unwrap`). `reject` answers Loki's exact 400 parse error and names dotted JSON keys in `detected_fields` by Loki's sanitized label (`http_method`, key in `jsonPath`); `accept` translates them to the dotted VictoriaLogs field and keeps dotted JSON keys in `detected_fields`; `auto` rejects in the Loki-compatible profile and accepts otherwise. See [Compatibility option matrix](#compatibility-option-matrix) |
| `-label-browse-extensions` | — | `auto` | `auto`, `on` or `off`: `limit`, `offset` and `search`/`q` on `/labels` and `/label/{name}/values`, a proxy extension Loki ignores. `auto` is off in the Loki-compatible profile unless `-label-values-indexed-cache=true`, on otherwise. Where they are ignored they are not part of the response cache key either, so requests that differ only in them share one cached answer. |
| `-error-response-message-field` | — | `true` | Deprecated and ignored: error bodies are Loki's text/plain message (and Prometheus JSON on the rules and alerts API), so there is no JSON envelope to add a message field to; the flag is still accepted so existing deployments start |
| `-detected-level-body-scan` | — | `true` | Derive `detected_level` like Loki for rows without a stored level field: the log line is read as JSON, then logfmt, then scanned for level keywords, with `unknown` as the fallback. `false` uses only stored fields (a stored `detected_level`, Loki's `log_level_fields` such as `level`, `severity`, `lvl`, `severity_text`, then `severity_number`) and answers `unknown` otherwise, which skips the per-line scan on large plain-text tenants but differs from Loki for lines that carry their level only in the text. Applies to log query responses, tail, `/detected_fields` and patterns collected from log queries; the `/patterns` endpoint's own sample always reads the line, and reads a row whose `_msg` VictoriaLogs replaced with `-backend-default-msg-value` as an ordinary line |
| `-query-plan-lowering` | — | `true` | Translate the queries the typed query-plan lowering covers with it instead of the string translator: log queries made of a stream selector, line filters (`\|=`, `!=`, `\|~`, `!~`), pattern filters (`\|>`, `!>`) and label filters, with no parser stage (`\| json`, `\| logfmt`, `\| line_format` and the rest are not covered). The lowering writes the same VictoriaLogs query as the translator, byte for byte, under every translator option (a CI gate over the whole query corpus), so answers, caches and VictoriaLogs requests do not change, except that a label called `not`, `in`, `options`, `and`, `or`, `contains_all`, `contains_any`, `contains_common_case` or `equals_common_case` is written quoted (`"not":="a"`), which VictoriaLogs needs and the string translator leaves out; a translation takes less CPU and fewer bytes than the translator's. A range function over an unwrapped label whose series a `\| keep` before the `\| unwrap` decides (`first_over_time({app="a"} \| json \| keep app, n \| unwrap n [5m])`) is also translated by the lowering, which groups by the labels the keep leaves, as Loki does; the string translator groups it by the stream (counted as `construct="UnwrapKeepIdentity"`). So is `sum`, `max`, `min` or `avg` over a range function taken per series of an unwrapped label after a `\| json` or `\| logfmt` with no keep (`sum by (app) (avg_over_time({app="a"} \| json \| unwrap n [5m]))`, on `query` and on `query_range` with the range up to the step), which the lowering groups by the stream and a hash of each line's parsed labels, Loki's series; the string translator groups it by the stream and each line (counted as `construct="UnwrapDynamicIdentity"`); also first, last, avg, stddev, stdvar, max, min or sum over time of an unwrapped label after a json or logfmt parser with no aggregation around it, which the proxy reads as one VictoriaLogs stats bucket per series where the raw read took every line, answering the raw read when the series cannot be named that way (counted as `construct="RangeAgg root ..."`). Every other query, and any query the lowering cannot translate, is translated by the string translator. Flipped translations are counted as `result="flipped"` in `loki_vl_proxy_lowering_shadow_total`. `false` is the rollback: every query is translated by the string translator, whose answers differ from Loki's on the series of a range function over an unwrapped label after a line filter, an error filter, a keep or a parser, and on `rate_counter` or `quantile` over such a read (each a registry case, for example `semantics/unwrap-per-series-identity-raw-rows`); the translator is frozen and those differences are removed with it. |
| `-query-stats-mode` | — | `loki` | How the `data.stats` object of `query`, `query_range`, `index/volume` and `index/volume_range` answers is filled (the Stats of Grafana's query inspector and the Logs Drilldown footer). `loki` emulates Loki's numbers: Loki's 1h pieces as `splits` and `shards`, the lines of the pieces a log query reads before its limit is filled (from the panel's count answer, else estimated from the answer), bytes as lines times the mean line size, the time in VictoriaLogs as `querierExecTime`, cache hits as Loki reports them. `victorialogs` reports what the proxy measured: the rows VictoriaLogs returned and their line bytes, a metric answer's own counts, VictoriaLogs calls as `splits`, nothing processed on a cache hit. See [API reference](api-reference.md#query-statistics-datastats) |
| `-query-stats-exact-log-lines` | — | `false` | With `-query-stats-mode=loki`, count a log query's lines processed with VictoriaLogs when its answer cannot give them (it filled its limit, or it filters lines) and the panel's count answer is not held: one timestamp-only count of its stream selector over the 1h pieces Loki reads, per log query cache miss. Fleet cost: one more VictoriaLogs request per log query miss on every replica. Off: estimated from the answer, capped at its entries times the pieces read |
| `-query-stats-exact-metric-bytes` | — | `false` | With `-query-stats-mode=loki`, read a metric query's bytes processed from VictoriaLogs: the line bytes of its stream selector over its window, with one volume request sent next to the query on each metric query cache miss (about six times the VictoriaLogs time of a count over the same window; cached like volume answers). Off: estimated as the lines counted times the selector's mean line size |
| `-patterns-enabled` | — | `true` | Enable `GET /loki/api/v1/patterns` (Grafana Logs Drilldown patterns view). When `false`, the endpoint returns an empty successful response (`{"status":"success","data":[]}`) |
| `-patterns-autodetect-from-queries` | — | `false` | Warm `/loki/api/v1/patterns` cache from successful `query` and `query_range` responses (global autodetect mode, opt-in) |
| `-patterns-exact-max-lines` | — | `200000` | Read at most this many lines of the range from VictoriaLogs to answer `/loki/api/v1/patterns` for a stream selector with the patterns Loki mines from the lines themselves (each stream and level apart, oldest line first, Loki's cluster limits); a range with more lines is answered from the counts (`-patterns-counts`). About 200 bytes of transfer per line and a sort in VictoriaLogs' memory; `0` turns it off |
| `-patterns-state-max-bytes` | — | `268435456` | Memory the `/loki/api/v1/patterns` state of all tenants may hold: each stream's clusters at each level, trained on every line read since the state was built from Loki's pattern retention (3h), so a refresh reads only the lines after what was read and a pattern's template comes from every line, as Loki's pattern ingester keeps them. Past it the least recently used tenant's state is dropped; `0` turns the state off |
| `-patterns-state-stream-idle` | — | `5m` | How long a stream may read no line before the `/patterns` state keeps only its patterns and samples |
| `-patterns-state-max-build-lines` | — | `2000000` | Build the `/patterns` state in the background for a selector whose lines over the 3h retention are more than `-patterns-exact-max-lines` and at most this many, an hour of lines at a time; its requests are answered from the counts until the state is built. `0` builds none |
| `-patterns-train-horizon` | — | `6h` | How far back a selector's `/patterns` state starts training its clusters (from the hour boundary, at least Loki's 3h retention). Loki's pattern chunks start at each cluster's first sample and a chunk is pruned once its last sample is over 3h old, so which samples the retention edge keeps follows when each cluster was first seen. Lines over the horizon count against `-patterns-exact-max-lines` and `-patterns-state-max-build-lines`. |
| `-patterns-loki-retain-for` | — | `0` (Loki's 3h) | Loki's `pattern_ingester.retain_for` the `/patterns` answers follow: a chunk of a cluster's samples is gone once its last sample is older than this. Set it to what the Loki you compare with runs with; the answer is only as exact as the two match. A longer value makes the pattern state train further back (`-patterns-train-horizon` is at least this). |
| `-patterns-loki-max-chunk-age` | — | `0` (Loki's 1h) | Loki's `pattern_ingester.max_chunk_age`: the span of one chunk of a cluster's samples (at most `-patterns-loki-retain-for`). |
| `-patterns-owner-forward-timeout` | — | `5s` | Longest a replica waits for the `/patterns` answer of the peer that holds the selector's pattern state before answering the request itself. One peer is asked per request; the owner stops its work for the request at the same time, and an owner whose state cannot answer the request replies so at once (the replica then answers from the range's own lines). A complete local range also caps the wait at `-peer-timeout`. `0` uses the default |
| `-patterns-owner-forward-margin` | — | `2s` | Part of a `/patterns` request's deadline kept for answering locally: the forward to the state's owner waits at most the time left minus this, and is skipped when nothing is left. Applies only to requests that carry a deadline: a client's `/patterns` request carries none today, so the forward is bounded by `-patterns-owner-forward-timeout` alone |
| `-patterns-full-range` | — | `false` | Opt-in: answer a `/patterns` range longer than Loki's pattern retention (3h) over all of it, which Loki does not: Loki's patterns from the state, their samples before the state's counted from VictoriaLogs a window at a time (each line in the pattern it matches as Drilldown's `\|>` filter matches it; settled windows cached and shared with peers). The default `false` answers the last 3h alone, as Loki does |
| `-patterns-scope` | — | `stream` | How `/patterns` mines a selector's lines. `stream` is Loki's pattern ingester: one miner per stream and level, so a pattern needs 30 lines in one stream's clusters. `selector` mines all the selector's streams with one miner per level, so streams that each hold a few lines (a stream label that changes per line, such as a trace id, or short-lived pods) share patterns, and a JSON line whose message is under Loki's 4 tokens is mined as the whole line; not Loki's answer. |
| `-patterns-counts` | — | `true` | Answer `/loki/api/v1/patterns` for a stream selector from VictoriaLogs' counts of every line in the range, at Loki's step; `false` samples lines |
| `-patterns-custom` | — | — | Static custom patterns prepended to every `/patterns` response. Accepts JSON string array or newline-separated text payload |
| `-patterns-custom-file` | — | — | File path for static custom patterns prepended to every `/patterns` response. Supports JSON string array or newline-separated text with optional `#` comments |
| `-patterns-persist-path` | — | — | Disk path for persisted patterns snapshot JSON file (empty disables persistence) |
| `-patterns-persist-interval` | — | `30s` | Periodic flush interval for in-memory patterns snapshot |
| `-patterns-startup-stale-threshold` | — | `60s` | Freshness threshold used by startup warm logic/peer snapshot cache |
| `-patterns-startup-peer-warm-timeout` | — | `5s` | Startup timeout for peer warm merge of pattern snapshots |
| `-field-mapping` | `FIELD_MAPPING` | — | JSON custom field mappings |
| `-field-mapping-label-mode` | `FIELD_MAPPING_LABEL_MODE` | (empty) | Which names of a mapped field answers show: unset (one name per field), `original`, `alias` or `both`. See [Field mapping label modes](#field-mapping-label-modes) |
| `-field-value-translation` | `FIELD_VALUE_TRANSLATION` | (empty) | JSON table of canonical values for a field: an alias in a stream selector matcher or an early label filter becomes its canonical value before any handler reads the query. See [Field value translation](#field-value-translation) |
| `-stream-fields` | — | — | Comma-separated `_stream_fields` labels used for stream selector optimization and label-surface hints |
| `-structured-metadata-series-identity` | — | `false` | Declare that every field VictoriaLogs stores for a row beside its stream fields is the row's Loki structured metadata: rows reach VictoriaLogs through the Loki push API or OTLP with the line stored as sent (`/insert/loki/api/v1/push?disable_message_parsing=1`), and no JSON or logfmt parsing at ingest, jsonline or other writer adds fields. Metric queries then name their series as Loki does, by the stream labels and the line's structured metadata (Loki's names: sanitized, `<name>_extracted` beside a stream label of the same name), so `count`, `avg`, `min`, `max`, `stddev`, `stdvar`, `topk`, `bottomk`, `sort`, `without`, binary operations and bare range functions read one value per Loki series. Each stats read of a series per stream, and each read of rows the proxy evaluates a metric from, lists the fields of its window (`field_names` and `stream_field_names`, cached per hour) and rebuilds every row's `_stream`; sums by labels read as before. A read whose fields cannot be listed fails the request rather than answer a series per stream. A line with a per-line `trace_id` is a series of its own on both sides: series counts, VictoriaLogs work and proxy memory grow with the lines of such streams, and an answer with a series per line can pass `-backend-max-buffered-response-bytes`: a top-level `query_range` answer of the bucket builder past it is streamed instead of refused (the series of the read held, never the encoded answer; the heavy-query slot held from the first heavy read to the end of the write; written within its lifetime, `-http-write-timeout` after the request started, at a minimum pace of `-backend-max-buffered-response-bytes` per `-http-write-timeout`, or cut off; kept in no cache; an error after the headers aborts the response), while answers some code reads back (`without` fold, binary operands, multi-tenant merge, a step the step layer raised, the Drilldown cut, offset) stay buffered and refused. An answer that is not folded whose stats read passes the stats body bound is read in time chunks whose buckets are merged per series (held to the tenant series limit), not from raw rows. Where the declaration is false, a field parsed out of the line at ingest splits series Loki would not split; sums are unchanged. In the Loki-compatible profile a log query reads the declaration too: a label filter before any parser reads the stored field VictoriaLogs matched (no row is dropped for a key of the JSON line of the same name, no refill is read) and such a field is structured metadata until a parser exposes the line's key, as Loki reads metadata pushed beside a JSON line; where the declaration is false the field is content of the line until a parser exposes it (`profiles/label-filter-on-line-field`) |
| `-structured-metadata-series-max-read-rows` | — | `250000` | With `-structured-metadata-series-identity`: the rows one VictoriaLogs stats read that takes the identity may group (one count per read). A read over it is sent in slices of its step buckets, one after another, and the answers joined (exact: every bucket depends only on its own rows); a read over it whose buckets cannot be read apart answers Loki's limit error. Bounds VictoriaLogs memory, which holds a stats group per series and bucket (a day of per-line `trace_id` in one read ran a 4 GiB VictoriaLogs out of memory; slices peaked at 0.9 GiB). Lower it for a smaller VictoriaLogs; `0` sends every read whole |
| `-service-name-stream-label-only` | — | `false` | Declare that VictoriaLogs stores `service_name` only as a stream label (or not at all) and `service.name` never as a regular field of a row whose stream has a `service.name` label. A positive `{service_name="x"}` matcher then also sends the stream filter `{service_name="x" or service_name="", service.name="x" or service_name="", service.name=""}` beside the derived `service_name` filter, so VictoriaLogs reads only the streams that can hold that service (with `service.name` as an OpenTelemetry stream field, that service's streams) instead of every stream in the window. Answers are unchanged while the declaration holds; where it does not, rows can be missed. See [service_name stream filter](#service_name-stream-filter) for the checks to run before turning it on |
| `-service-name-stream-route` | — | `false` | Off by default; opt in only for a large, mostly idle VictoriaLogs: it lowered throughput under load (see [service_name stream filter](#service_name-stream-filter)). Read a log query of one service (`{service_name="x"}`, a positive matcher with a value) from the streams that can hold it, through VictoriaLogs' stream index, when a VictoriaLogs read sent beside it over the same window and tenant finds no row the narrowing leaves out; otherwise the read is sent again with the derived filter alone. Answers are those of the derived filter. One more VictoriaLogs read per log read, which reads the other streams: log reads get shorter, VictoriaLogs' work does not drop. See [service_name stream filter](#service_name-stream-filter) |
| `-service-name-stream-route-min-window` | — | `30m` | Shortest log read window `-service-name-stream-route` narrows. `0` narrows every window |
| `-service-name-stream-route-violation-ttl` | — | `1h` | How long a found row keeps that tenant's service on the derived filter alone, with no read beside it (memory, pushed to the peers). `0` remembers nothing |
| `-extra-label-fields` | `EXTRA_LABEL_FIELDS` | — | Comma-separated additional VL fields to expose on label-facing APIs and alias resolution paths (for example `host.id,k8s.cluster.name`) |

Configure `-label-style` and `-metadata-field-mode` with flags (or Helm `extraArgs`). The `LABEL_STYLE` and `METADATA_FIELD_MODE` environment variables do not override the current defaults.

### Label Style Modes

| Mode | When to Use | Response | Query |
|---|---|---|---|
| `passthrough` | VL stores underscore labels (Vector/FluentBit normalize) | No translation | No translation |
| `underscores` (default) | VL stores OTel dotted labels (OTLP direct) | `service.name` → `service_name` | `{service_name="x"}` → VL `"service.name":"x"` |

### Custom Field Mappings

```bash
./loki-vl-proxy -label-style=underscores \
  -field-mapping='[{"vl_field":"my_trace_id","loki_label":"traceID"}]'
```

A field can have more than one mapping. Queries and `/loki/api/v1/label/{name}/values` accept every `loki_label`.

### Field value translation

A field can hold several spellings of one value: an ingest pipeline rewrites `production`, `prd` and `live` to `prod` for the sources that pass through it, while an alert, a dashboard or an old client still asks for `production`. `-field-value-translation` (env `FIELD_VALUE_TRANSLATION`, Helm `extraArgs.field-value-translation`) names one canonical value for each class of spellings of a field. The field is given by its VictoriaLogs name, as in `-field-mapping`:

```bash
./loki-vl-proxy \
  -field-mapping='[{"vl_field":"deployment.environment","loki_label":"env"}]' \
  -field-value-translation='[{"vl_field":"deployment.environment","classes":[
    {"canonical":"prod","aliases":["production","prd","live"]},
    {"canonical":"stage","aliases":["staging","stg"]},
    {"canonical":"dev","aliases":["development"]}]}]'
```

An alias in a query is replaced by its canonical value in the request rewrite, before the response cache, the query plan, the translator or a proxy-evaluated step reads the query. It is one value in, one value out: the match is never widened, and a query that already uses the canonical value reaches VictoriaLogs byte for byte as it does without the flag.

| Query | Reaches VictoriaLogs as |
| --- | --- |
| `{env="production"}` | `{env="prod"}` |
| `{env!="staging"}` | `{env!="stage"}` |
| `{env=~"production\|staging"}`, `{env=~"(?:production\|staging)"}` | `{env=~"prod\|stage"}`, `{env=~"(?:prod\|stage)"}` |
| `{env="prod"}`, `{env="qa"}` (a value in no class) | unchanged |
| `{env=~"production\|prod.*"}` (a regex that is not a plain alternation) | unchanged |
| `{app="x"} \| json \| env="staging" or env="live"` (a label filter behind a parser) | `{app="x"} \| json \| env="stage" or env="prod"` |
| `{app="x"} \| (env="live" and a="b") or status>=500` | `{app="x"} \| (env="prod" and a="b") or status>=500` |
| `{app="x"} \| drop env="staging"` | `{app="x"} \| drop env="stage"` |
| `sum by (env) (rate({env="production"}[5m])) / sum(rate({env="live"}[5m]))` | each selector translated |
| `{app="x"} \| label_format env=other \| env="staging"` (the label is assigned by the pipeline) | unchanged |

What it reads, in every query type and every route that takes a query (`query`, `query_range`, `series`, `labels`, label values, `index/stats`, `index/volume`, `index/volume_range`, `detected_fields`, `detected_labels`, `patterns`, `tail`, `format_query`, `delete`):

- The matchers of a stream selector in a log query, in a metric query at any depth, in a binary expression, in `label_replace`, and in the `match[]` and `match` selectors.
- A label filter in any position of a pipeline, with `and`, `or`, commas and parentheses, also behind `json`, `logfmt`, `regexp`, `pattern`, `unpack`, `drop` and `keep`. In the Loki-compatible profile a name that is also a stored field reads the stored field (a parsed label of the same name is `name_extracted`), so the translation is the same behind a parser.
- The matchers of a `drop` or `keep` stage.
- `=` and `!=` by value. `=~` and `!~` when the regex is a plain alternation of literals (letters, digits, `_`, `-`, any non-ASCII text), alone or in one group. Every other regex is left as written.
- A name in the query reaches its field through the label translator, so a field mapping (`env`) and the underscore name (`deployment_environment`) both read the configured field. A name that a `label_format` assigns is not translated for the rest of that pipeline: the label then holds a template result, not the stored field.

How it stays correct:

- The text is edited in place, at the string literals only, so the rest of the query keeps the client's spelling. The parsed query is the definition of the result: the edit is applied only when the parse of the edited text is exactly the parse of the original with the same values translated. A construct that the scan does not reach, or a text that the parser reads otherwise, makes the two differ, and the query is then sent as it was: a query is never partly translated. `loki_vl_proxy_internal_operation_total{operation="field_value_translation"}` counts `translated`, `incomplete` (the scan and the tree disagree) and `invalid` (the edited text is not a valid query).
- A query the validation rejects is left as sent, so an error answer names the text as sent, with Loki's position.
- The result is memoised by the query as sent (1,024 queries), so an alert rule evaluated every minute costs one lookup. A reload of the field mappings clears the memo.
- An ambiguous table fails at startup, naming the flag: an alias in two classes, an alias that is another class's canonical value, an empty value, a mode other than `translate`.

What it does not do:

- It does not change stored data and it does not rewrite answers. A row stored with an alias is not found by a query for the canonical value: normalize the source at ingest, which is the better fix wherever it is possible.
- It does not widen a query to match every spelling of a class.

Every replica needs the same table: the response cache and the peer cache are keyed by the translated query.

### Field mapping label modes

`-field-mapping-label-mode` (env `FIELD_MAPPING_LABEL_MODE`, Helm `extraArgs.field-mapping-label-mode`) selects the names a mapped field has in answers: the label list (`/loki/api/v1/labels`, `/loki/api/v1/detected_labels`, the volume `targetLabels`), stream labels of log lines (query, tail) and series labels (`/loki/api/v1/series`, metric results), structured metadata, and detected fields (`/loki/api/v1/detected_fields` and `/detected_field/<name>/values`). In every mode, queries, filters, groupings and value lookups accept every name a mapping gives a field.

Two terms:

- the **own name** of a field is its stored name formatted by `-label-style` for labels (`k8s.namespace.name` is `k8s_namespace_name` with `underscores`, itself with `passthrough`) and by `-metadata-field-mode` for structured metadata and detected fields (`native`: the stored name; `translated`: the `-label-style` name; `hybrid`: both);
- its **aliases** are the `loki_label`s of its mappings that differ from the `-label-style` name, in `-field-mapping` order. A `loki_label` given to two fields belongs to the later mapping only.

| Mode | A mapped field shows |
|---|---|
| unset (default) | one name in every answer: the `loki_label` of the field's last mapping |
| `original` | its own name only, no alias |
| `alias` | its aliases only, in every `-metadata-field-mode`; its own name when it has no alias |
| `both` | its own names and its aliases; a name that is the same string under both (`passthrough`) once |

A field without a mapping shows the same names in every mode. Stream and series labels carry one name per field in unset, `original` and `alias` (in `alias` the last alias); in `both` they carry every listed name (the aliases and the `-label-style` name) with the field's value.

For `k8s.pod.name` (a stream field) mapped to `pod`, and `k8s.namespace.name` (structured metadata) mapped to `namespace`:

| `-label-style` | mode | `-metadata-field-mode` | label list, stream and series labels (`k8s.pod.name`, a stream field mapped to `pod`) | structured metadata and detected fields (`k8s.namespace.name`, mapped to `namespace`) |
|---|---|---|---|---|
| `underscores` | unset | `translated` | `pod` | `namespace` |
| `underscores` | unset | `native` | `pod` | `k8s.namespace.name` |
| `underscores` | unset | `hybrid` | `pod` | `k8s.namespace.name`, `namespace` |
| `underscores` | `original` | `translated` | `k8s_pod_name` | `k8s_namespace_name` |
| `underscores` | `original` | `native` | `k8s_pod_name` | `k8s.namespace.name` |
| `underscores` | `original` | `hybrid` | `k8s_pod_name` | `k8s.namespace.name`, `k8s_namespace_name` |
| `underscores` | `alias` | `translated` | `pod` | `namespace` |
| `underscores` | `alias` | `native` | `pod` | `namespace` |
| `underscores` | `alias` | `hybrid` | `pod` | `namespace` |
| `underscores` | `both` | `translated` | `k8s_pod_name`, `pod` | `k8s_namespace_name`, `namespace` |
| `underscores` | `both` | `native` | `k8s_pod_name`, `pod` | `k8s.namespace.name`, `namespace` |
| `underscores` | `both` | `hybrid` | `k8s_pod_name`, `pod` | `k8s.namespace.name`, `k8s_namespace_name`, `namespace` |
| `passthrough` | unset | `translated` | `pod` | `namespace` |
| `passthrough` | unset | `native` | `pod` | `k8s.namespace.name` |
| `passthrough` | unset | `hybrid` | `pod` | `k8s.namespace.name`, `namespace` |
| `passthrough` | `original` | `translated` | `k8s.pod.name` | `k8s.namespace.name` |
| `passthrough` | `original` | `native` | `k8s.pod.name` | `k8s.namespace.name` |
| `passthrough` | `original` | `hybrid` | `k8s.pod.name` | `k8s.namespace.name` |
| `passthrough` | `alias` | `translated` | `pod` | `namespace` |
| `passthrough` | `alias` | `native` | `pod` | `namespace` |
| `passthrough` | `alias` | `hybrid` | `pod` | `namespace` |
| `passthrough` | `both` | `translated` | `k8s.pod.name`, `pod` | `k8s.namespace.name`, `namespace` |
| `passthrough` | `both` | `native` | `k8s.pod.name`, `pod` | `k8s.namespace.name`, `namespace` |
| `passthrough` | `both` | `hybrid` | `k8s.pod.name`, `pod` | `k8s.namespace.name`, `namespace` |

Without the flag, detected fields leave out a structured metadata field named `namespace`, `cluster` or `app`, as before; the other modes list an alias of that name. The full matrix (two aliases of a field, unmapped fields, every surface) is `internal/proxy/testdata/field_mapping_name_matrix.golden`, held by `TestFieldMappingLabelMode_NameMatrix`, which also asks every shown name back through label values, volume target labels, detected field values, a label filter and instant and range groupings.

```bash
./loki-vl-proxy -field-mapping-label-mode=both \
  -field-mapping='[{"vl_field":"k8s.namespace.name","loki_label":"namespace"}]'
```

In `original`, `alias` and `both`:

- The `-label-style` name of a mapped field is also a query name for it (`{custom_team="core"}` for `custom.team` mapped to `team`), unless a mapping gives that name to another field. A separate stored field of that name (`custom_team` beside `custom.team`) is then no longer queried by it.
- A grouping by any name of a mapped field answers under that name (`sum by (node) (...)` for `k8s.node.name` mapped to `node` and `nodename` answers `{node=...}`).
- `/labels` lists the names of a field only when VictoriaLogs reports the field in the window. Declared names (`-stream-fields`, `-extra-label-fields`) are listed whenever the window has data: in `alias` and `both` a declared mapping name as declared (a declared `namespace` stays `namespace`), in `original` under the field's own name, and another declared field that VictoriaLogs does not report under its own name. A field that is not a VictoriaLogs stream field is never reported, so declare an alias to list it.
- `detected_labels` shows each listed name with the field's cardinality. A volume request answers under whichever name `targetLabels` (or the selector) asks for, and `aggregateBy=labels` without `targetLabels` counts every listed name.
- When a name of a mapped field is also the name of a stored field, listings hold it once, queries for it read the mapped field, and an entry that holds both fields shows it once in structured metadata, with the mapped field's value. Give aliases names no stored field uses.
- In `alias` and `both`, a key a `| json` or `| logfmt` stage extracts under the name of an alias is read as Loki reads a parsed label that collides with a stream label. Where the entry's stream holds the alias's field, the parsed value is `<alias>_extracted` (in `detected_fields`, `/detected_field/<alias>_extracted/values`, log answers, label filters and groupings) and the alias itself is the stream label; where the stream lacks the field, the parsed key is the alias (`sum by (pod) (count_over_time({…} | logfmt [5m]))` groups such entries by their parsed `pod`). A stream that stores a field named like the alias itself (a `pod` stream field that was never renamed) holds the stream label there: a filter or grouping on `pod` after a parser reads that stored value, which the parser overwrites in VictoriaLogs (it is copied aside before the parser), and the parsed key is `pod_extracted`. A stored field whose alias a stream carries is not listed by `detected_fields`, and `/detected_field/<alias>/values` lists only the parsed values Loki lists (none where every stream holds the field), never the stream label's values.

In `both`, a log line (query_range, query and live tail) gets the names on its stored stream labels before its `| drop` and `| keep` stages and before its parsed labels join: a key a parser extracts keeps its one name, as in Loki. A `| keep` or `| drop` of one name acts on that name only, for a field stored in the stream or outside it: `| keep pod` keeps `pod` only, and `| drop pod` keeps `k8s_pod_name`. The names of series labels are added as the answer leaves the query, query_range and series routes, after every evaluation step, so groupings, `without`, binary matching and `label_replace` run on one name per field, as in `alias`: series counts, values and matching are the alias mode's. A grouped answer keeps only the labels it names: a field that `by()`, `on()`, `group_left()` or `group_right()` names gains no other name, a name a `without()` lists is never added, and a label an answer already carries (a `label_replace` target) keeps its value. Effects to expect when switching a deployment to `both`:

- ungrouped metric results (and alert rules over them) carry one more label per name of a mapped stream field, so an alert keyed on its labels can fire once more as a new series;
- the new names start with a cold cache: the mode has its own cache entries;
- a `sum without (k8s_node_name)` keeps the other names of the field (`nodename`, `node`), as a Loki that stored both names would;
- the `-label-style` name of a mapped field with an alias is a stream label like the alias: a key a `| json` or `| logfmt` stage extracts under it (`k8s_pod_name=x` in the line of a stream holding `k8s.pod.name`) is `k8s_pod_name_extracted` beside the `k8s_pod_name` stream label, in log answers and live tail, `detected_fields`, field values, filters and `_extracted` groupings, as a Loki that stored both names answers;
- a stream that stores a field named like the alias itself (`pod`, never renamed) also gains the `-label-style` name (`k8s_pod_name`) with that value, which a Loki storing both names would not hold there (a parsed `k8s_pod_name` keeps its name on such a stream, since only a stream that stores the mapped field collides with the `-label-style` name: it replaces the added label in an answer without categorized labels, and stands beside it under `parsed` in a categorized one), and a grouping by the `-label-style` name reads the parsed alias, not the parsed `-label-style` key, where the stream lacks the mapped field (known issues);
- answers grow by the added labels, and the route reads the whole JSON answer and writes it again once (no streaming in this mode; a cached answer is rewritten on each hit).

The mode changes no VictoriaLogs request count. Replicas in `original`, `alias` or `both` keep their own cache entries (memory, disk and peers), which also carry the `-metadata-field-mode`; replicas that leave the flag unset share them with builds that predate the flag.

### Custom Drilldown Patterns

Examples:

```bash
# Inline JSON list
./loki-vl-proxy \
  -patterns-custom='["time=\"<_>\" level=info msg=\"finished unary call\"","grpc.code=<_> grpc.method=<_>"]'

# File-backed list (JSON array or newline-separated text)
./loki-vl-proxy \
  -patterns-custom-file=/etc/loki-vl-proxy/custom-patterns.json
```

### Extra Label Fields (`-extra-label-fields`)

Use this when you need explicit label exposure and alias resolution for fields that are not always discoverable from `stream_field_names`.

What it affects:

- `GET /loki/api/v1/labels`: appends configured fields to the label set.
- `GET /loki/api/v1/label/{name}/values`: resolves underscore↔dot aliases for custom fields.
- `GET /loki/api/v1/index/volume` and `GET /loki/api/v1/index/volume_range`: resolves `targetLabels` aliases (for example `host_id` -> `host.id`) before backend grouping.

How values are handled:

- Accepts a comma-separated list.
- Entries are normalized to canonical VL field names by translator rules.
- Duplicates are removed.
- It extends exposure and aliasing only; it does not create or index fields in VictoriaLogs.

Caching and limits:

- It reuses existing label-path caches (`/labels` and `/label/{name}/values`), so repeated lookups do not repeatedly rescan backend metadata.
- There is no dedicated hard cap on how many entries you can set in `-extra-label-fields`; behavior is intentionally open to match VictoriaLogs field discovery.
- Existing proxy safeguards still apply (endpoint TTLs, backend timeouts, and standard response-size protections).
- Practical guidance: keep this list focused on fields you want Loki users to filter on frequently; very large lists can add UI noise in Grafana.

Examples:

```bash
# Conservative Loki-facing UX + explicit custom fields
./loki-vl-proxy \
  -label-style=underscores \
  -metadata-field-mode=translated \
  -emit-structured-metadata=true \
  -extra-label-fields='host.id,k8s.cluster.name,custom.stage.name'
```

```bash
# Equivalent via env
export EXTRA_LABEL_FIELDS='host.id,k8s.cluster.name,custom.stage.name'
./loki-vl-proxy -label-style=underscores -metadata-field-mode=translated
```

When to also use `-field-mapping`:

- Use `-extra-label-fields` to extend discovery and alias resolution.
- Use `-field-mapping` when you need a non-default alias name (for example `custom.stage.name` &lt;-&gt; `stage_alias`).

### Indexed Label Values Browse Cache (Optional)

This mode is designed for very high-cardinality labels (for example `k8s_pod_name`) where returning every value on first browse is expensive.

| Flag | Env | Default | Description |
|---|---|---|---|
| `-label-values-indexed-cache` | — | `false` | Enable indexed hotset browsing for `GET /loki/api/v1/label/{name}/values` |
| `-label-values-hot-limit` | — | `200` | Default values returned for empty-query browse when `limit` is not specified |
| `-label-values-index-max-entries` | — | `200000` | Maximum indexed values retained per tenant+label in memory |
| `-label-values-index-persist-path` | — | — | Disk path for persisted label-values index snapshot (JSON) |
| `-label-values-index-persist-interval` | — | `30s` | Periodic snapshot flush interval |
| `-label-values-index-startup-stale-threshold` | — | `60s` | Disk snapshot freshness threshold before peer warm fallback |
| `-label-values-index-startup-peer-warm-timeout` | — | `5s` | Startup timeout for peer warm fallback |

Behavior when enabled:

- Empty-query browse (`query` omitted or `query=*`) serves a hot subset first.
- Supports optional pagination-style parameters on the same endpoint: `limit` and `offset`.
- Supports optional in-proxy value filtering with `search` (alias `q`), without forcing a full backend refetch when index is warm.
- Query-scoped requests (`query={...}`) keep standard behavior and still update index state.
- The index is not time-scoped. Once a label has indexed values, empty-query browse returns them for any `start`/`end`, including values only seen in other windows. The first browse of a label that is not indexed yet, and every query-scoped request, reads the full requested range from VictoriaLogs.
- Label names are case-sensitive. For example, `pod` and `Pod` keep separate sets of values, even when a value search ignores case.
- Startup warm order: restore disk snapshot first, then warm from peer cache when disk snapshot is stale/missing.
- The first upgrade to snapshot format v2 discards v1 snapshots because they combined labels that differed only in case. Expect a cold read per label until a compatible peer or a new listing fills the index. Older replicas can still serve combined values until upgraded.
- Rolling update safety: graceful shutdown writes a final snapshot before exit.
- Readiness behavior: `/ready` stays `503` until label-values startup warm is finished.

Example:

```bash
./loki-vl-proxy \
  -label-values-indexed-cache=true \
  -label-values-hot-limit=200 \
  -label-values-index-max-entries=200000 \
  -label-values-index-persist-path=/cache/label-values-index.json \
  -label-values-index-persist-interval=30s \
  -label-values-index-startup-stale-threshold=60s \
  -label-values-index-startup-peer-warm-timeout=5s

Sizing guidance:

- RAM estimate per label key: `label-values-index-max-entries * ~96 bytes`.
- Disk snapshot estimate per label key: roughly `~60%` of RAM estimate.
- Total footprint scales with `(tenant_count * indexed_label_count)`.
```

### Patterns Persistence (Optional, Recommended For Drilldown)

Enable this to keep detected `/loki/api/v1/patterns` results warm across rolling restarts and fleet members.

Behavior:

- Pattern cache entries are retained long-term and updated in-place by cache key.
- Every detected pattern response is appended to the in-memory snapshot map (no periodic TTL-based pruning in snapshot state).
- Optional global autodetect (`-patterns-autodetect-from-queries=true`) passively mines successful `query` and `query_range` responses and pre-warms matching `/patterns` cache keys.
- With `-patterns-exact-max-lines` (default 200000), a stream selector whose range holds at most that many lines is answered by reading the lines (a count query, then the lines sorted by stream and time) and mining them as Loki's pattern ingester does: each stream and level apart, oldest line first, at most 300 clusters per stream and level, and only the patterns with at least 30 lines in the range. Memory is that of the clusters, not the lines; a failed or too large read falls back to the counts.
- With `-patterns-state-max-bytes` (default 256 MB), a stream selector whose lines over Loki's pattern retention (the last 3 hours) are at most `-patterns-exact-max-lines` is answered from a pattern state kept per tenant, as Loki's pattern ingester keeps its own: each stream's clusters at each level, trained on every line once, with samples every 10 s. The first request reads the selector's lines from `-patterns-train-horizon` back (default 6h, at least the retention); a refresh reads only the lines after what was read (from 10 s before, a line not newer than its stream's newest being skipped as Loki skips it). A pattern's text is its template from every line read and its samples those inside the range, cut as Loki's pattern ingester cuts them: a cluster's samples sit in chunks of one hour from its first sample, a chunk is gone once its last sample is older than the retention, and the steps between two chunks are not filled (the horizon is what makes the clusters' first samples, and so the chunk edges, the same as Loki's; where Loki's retention starts depends on when its ingester pruned during a bulk push, and is the one difference left); a range that starts before the retention has Loki's patterns; with `-patterns-full-range` (default) their samples before the state's are counted from VictoriaLogs, so a 24h or 7d chart covers the whole range, and without it the range has the retention's samples alone, as on Loki. A stream idle for `-patterns-state-stream-idle` keeps only its patterns and samples. A selector with more lines than `-patterns-exact-max-lines` over the retention, up to `-patterns-state-max-build-lines`, has its state built in the background (an hour of lines at a time, one build at a time) and is answered from the counts until then. The state is per proxy and lost on restart; answers are cached and shared with peers as other answers are. With peers, the replica that owns the selector's key in the peer ring holds its state: another replica forwards the request to it (one peer per request, for at most `-patterns-owner-forward-timeout`), and an owner whose state cannot answer the request replies so at once, so the replica answers it from the range's own lines (with the owner's count of them) without waiting or building a second state.
- With `-patterns-full-range`, a VictoriaLogs memory refusal while counting earlier samples splits the missing window range in half, down to one window. A successful smaller read supplies the size for subsequent requests. If a required read still fails, the proxy returns an error and stores no chart or snapshot for that request. It can reuse complete windows on retry. Look for `patterns_history:split` and `patterns_history:error` in the request operations.
- A replica with a complete local range still asks the owner first. It waits at most `-peer-timeout` (default 2s) or the remaining forward budget, whichever is shorter. A busy, missing or incomplete local state keeps the normal forward budget. After a timeout the replica checks the state again before using it. A moving range can require a refresh. This budget covers the forward, not presence checks or local work.
- When the requested range lies inside retention and its count alone exceeds both build limits, the owner stops the retention count and returns the range count to its peer. For a timed-out forward look for `patterns_fallback:timeout` alongside `patterns_owner:peer_failed` in the request's operation breakdown. `flow.served=local` alone does not establish a timeout.
- A `/patterns` request stops when its client leaves: it sends no more VictoriaLogs reads, and it waits for a selector's pattern state only as long as its client waits. While a background build reads a window of a selector's lines, a request for the selector is answered from the counts at once. A request whose client left stores no answer in the patterns cache, so the next complete request counts the history again.
- With `-patterns-counts` (the default), a range above that is counted by VictoriaLogs over the whole range: two stats queries count every line per level and message (numbers collapsed), one per step, with the lines of a level's streams mined together (Loki mines each stream apart). A long range is read window by window and mined in one pass. For steps that split a 10 s sample, VictoriaLogs counts whole samples and sums their counts by step in the same query. Samples sit at Loki's step (the request's, or the range over 250 points, never under 10 s) on the steps that have lines. A request with more rows than `-patterns-max-counts-rows`, or with rows without a message, samples lines instead.
- Snapshot is persisted to disk periodically and on graceful shutdown.
- Startup restore order: disk snapshot first, then peer merge (newest entry wins per cache key).
- Readiness stays `503` during startup warm when patterns persistence is configured.

Operational guidance:

- For restart-safe persistence, run StatefulSet + PVC and set `-patterns-persist-path` to a writable mounted path.
- If `-patterns-persist-path` is set but not writable, proxy startup fails fast with a clear error.
- If `-patterns-persist-path` is not set, patterns still work, but persistence is disabled (cold start after restart).

Sizing guidance:

- Endpoint clamp: max returned patterns per request is `1000`.
- Approximate persisted bytes:
  - `snapshot_size ~= sum(pattern_response_payload_bytes_per_cached_query_key)`
  - Rule of thumb per pattern entry: `~(120 bytes base + pattern length + ~24 bytes per sample bucket)`
- Real footprint depends on:
  - number of unique `(tenant, rawQuery)` keys,
  - sample bucket count per pattern (`step`, query range),
  - pattern text length distribution.

References:

- Loki patterns API: https://grafana.com/docs/loki/latest/reference/loki-http-api/#patterns-detection
- Grafana Logs patterns UI: https://grafana.com/docs/grafana/latest/visualizations/simplified-exploration/logs/patterns/

### Metadata Field Modes

| Mode | When to Use | Field APIs |
|---|---|---|
| `native` | You want only raw VictoriaLogs field names | `service.name`, `k8s.pod.name` |
| `translated` | Default. You want strict Loki-style field names only | `service_name`, `k8s_pod_name` |
| `hybrid` | You need Loki compatibility plus OTel-native correlation | Both native dotted names and translated aliases |

The default `-metadata-field-mode=translated` exposes only Loki-style aliases. `-metadata-field-mode=hybrid` keeps the label surface Loki-compatible while making field-oriented APIs like `detected_fields` and `detected_field/{name}/values` expose both `service.name` and `service_name` when they differ.

### Compatibility Profiles

The three flags below define the compatibility profile:

- `-label-style`
- `-metadata-field-mode`
- `-emit-structured-metadata`

| Profile | Settings | Best For |
|---|---|---|
| Loki/Grafana conservative (default) | `label-style=underscores`, `metadata-field-mode=translated`, `emit-structured-metadata=true` | Strict Loki-style field naming plus Explore/Drilldown event metadata |
| Drilldown/OTel mixed mode | `label-style=underscores`, `metadata-field-mode=hybrid`, `emit-structured-metadata=true` | Grafana + OTel correlation where both dotted and translated field names are useful |
| Native VL field surface | `label-style=passthrough`, `metadata-field-mode=native`, `emit-structured-metadata=true` | Consumers that prefer raw VictoriaLogs field names and structured metadata |

The Loki/Grafana conservative profile is the **Loki-compatible profile**: the
proxy holds requests to Loki's contract as well as responses. A dotted name in
LogQL (`| k8s.namespace.name="x"`, `by (k8s.pod.name)`, `{service.name="x"}`)
is answered with Loki's exact 400 parse error - line, column and expected-token
list included - on query, query_range, tail and every selector parameter
(labels, label values, series, index, patterns, detected fields), before any VictoriaLogs
call; the label endpoints ignore `limit`, `offset` and `search` the way Loki
does. Both follow from `-logql-dotted-names=auto` and
`-label-browse-extensions=auto`, which match the profile; set either
explicitly to keep an extension with Loki's names, or Loki's grammar with the
hybrid or native names. The hybrid and native modes expose dotted
VictoriaLogs names, so with `auto` they keep accepting dotted names in queries
and keep the browse parameters: those are documented extensions, not Loki
behaviour.

There is no single profile flag: the flags already default to the
Loki-compatible profile, each also changes one surface on its own (for example
`-emit-structured-metadata=false` for clients that reject metadata objects),
and a profile flag would need precedence rules against them. Set the flags
explicitly to pin a profile; the [option matrix](#compatibility-option-matrix)
lists what each combination does.

For tuple behavior and endpoint-level details, see [API Reference](api-reference.md).
For support scope by product/version track, see [Compatibility Matrix](compatibility-matrix.md).

If you must interoperate with legacy clients that reject metadata objects in `categorize-labels` mode, explicitly set `-emit-structured-metadata=false`.

### Compatibility option matrix

Every option below is its own flag, and any combination is supported. The
Loki-compatible profile is the default; each extension can be turned on alone
without leaving it, and each Loki behaviour can be turned off alone.

| Option | Values (default first) | Loki behaviour | What the other values do |
|---|---|---|---|
| `-label-style` | `underscores`, `passthrough` | `underscores`: stream labels and label names sanitized (`service.name` -> `service_name`) | `passthrough`: VictoriaLogs field names as stored, dots included |
| `-metadata-field-mode` | `translated`, `hybrid`, `native` | `translated`: `detected_fields` and structured metadata under Loki's names only | `hybrid`: both the dotted and the Loki name; `native`: the dotted name only |
| `-emit-structured-metadata` | `true`, `false` | `true`: `categorize-labels` 3-tuples carry structured metadata and parsed fields | `false`: the metadata object stays empty, for clients that reject it |
| `-logql-dotted-names` | `auto`, `reject`, `accept` | `reject`: a dotted name is Loki's 400 parse error; dotted JSON keys appear in `detected_fields` as Loki's sanitized label with the key in `jsonPath` | `accept`: dotted names are translated to the dotted VictoriaLogs field; `detected_fields` keeps dotted JSON keys. `auto` = `reject` exactly when `-label-style=underscores` and `-metadata-field-mode=translated` |
| `-label-browse-extensions` | `auto`, `on`, `off` | `off`: `limit`, `offset`, `search`/`q` are ignored on the label endpoints, cache keys included | `on`: the browse window applies (hot set first with `-label-values-indexed-cache`). `auto` = `off` in the Loki-compatible profile without `-label-values-indexed-cache`, `on` otherwise |
| `-error-response-message-field` | `true`, `false` | deprecated and ignored: error bodies are Loki's text/plain message | the same text; the previous `{status, errorType, error, message}` JSON envelope is gone |
| `-align-queries-with-step` | `true`, `false` | `true`: Loki with `query_range.align_queries_with_step` on (its example configuration and Helm chart): metric `query_range` bounds move down to the step grid; see [Drilldown and Metric Stats Controls](#drilldown-and-metric-stats-controls) | `false`: Loki's flag default; the proxy evaluates at the start the client sent |
| `-label-values-max-response-bytes` | `67108864` | label values fail with Loki's `ResourceExhausted` 500 past the querier's message size | raise it (per tenant too) to answer larger label value lists; `268435456` is the previous implicit bound |
| `-series-max-response-bytes` | `1073741824` | a `/series` answer fails with Loki's `ResourceExhausted` 500 past the size where Loki's ingester message passes `grpc_server_max_send_msg_size` (about 1 GiB of JSON with a 64 MiB limit) | lower it to protect replica memory; before this flag the answer had no bound but the 256 MiB coalescer ceiling, which answered with a non-Loki text |

What each combination of the three profile flags does with the `auto`
settings (the unit test `TestCompatOptionMatrix` checks every combination of
all six options: dotted-name handling, browse parameters, structured-metadata
keys and `detected_fields` names):

| `-label-style` | `-metadata-field-mode` | Labels | Structured metadata / detected fields | Dotted names in LogQL (`auto`) | Browse params (`auto`) | e2e variant |
|---|---|---|---|---|---|---|
| `underscores` | `translated` | `service_name` | `http_target` | rejected, Loki's error | ignored (on with the indexed cache) | `loki-vl-proxy`, `-underscore`, `-patterns-autodetect`, `-translated-metadata`, `-vmauth`, `-tail*` |
| `underscores` | `hybrid` | `service_name` | `http.target` and `http_target` | accepted | honoured | `loki-vl-proxy-otel-hybrid` |
| `underscores` | `native` | `service_name` | `http.target` | accepted | honoured | `loki-vl-proxy-native-metadata` |
| `passthrough` | `translated` | `service.name` | `http.target` (nothing to translate) | accepted | honoured | (unit test only) |
| `passthrough` | `hybrid` | `service.name` | `http.target` | accepted | honoured | (unit test only) |
| `passthrough` | `native` | `service.name` | `http.target` | accepted | honoured | (unit test only) |

`-emit-structured-metadata=false` empties the metadata object in any row
(`loki-vl-proxy-no-metadata` runs it with the Loki profile). Combinations that
mix the rows are valid: `-metadata-field-mode=translated -logql-dotted-names=accept`
keeps Loki's names in every response while still running queries a user wrote
with dotted names; `-metadata-field-mode=hybrid -logql-dotted-names=reject`
shows both spellings but holds queries to Loki's grammar (the dotted spelling
then cannot be queried, so it is only useful for display). With
`-label-style=passthrough` the labels themselves carry dots, so rejecting
dotted names leaves them unqueryable; keep `accept` there.

### Maximum Loki Compatibility — Annotated Configuration

This is the recommended starting point when your priority is full compatibility with Grafana's Loki datasource and Logs Drilldown. Copy, adjust the backend URL, and run.

```bash
./loki-vl-proxy \
  # ── Backend ──────────────────────────────────────────────────────────────
  -backend=http://victorialogs:9428 \   # VictoriaLogs HTTP API address
  \
  # ── Label translation: maximum Loki compatibility ─────────────────────────
  # OTel dotted labels (service.name, k8s.pod.name) are translated to Loki-style
  # underscores (service_name, k8s_pod_name) in every response.
  # Queries written with underscores are rewritten to dotted before hitting VL.
  -label-style=underscores \
  \
  # ── Metadata field exposure ────────────────────────────────────────────────
  # "translated" exposes only underscore-style labels in detected_fields and
  # detected_labels.  This gives Grafana a clean, Loki-identical field list
  # with no dotted duplicates in the fields panel.
  -metadata-field-mode=translated \
  \
  # ── Structured metadata (3-tuple responses) ────────────────────────────────
  # Required for Grafana 10+ Loki datasource "categorize-labels" mode.
  # Enables per-line label context in log details panel without extra queries.
  # Default is true; listed here explicitly so the intent is visible.
  -emit-structured-metadata=true \
  \
  # ── Patterns (Logs Drilldown) ──────────────────────────────────────────────
  # Enables GET /loki/api/v1/patterns used by the Patterns tab in Logs Drilldown.
  # Default is true.  Set false only if you do not use the Drilldown plugin.
  -patterns-enabled=true
```

**Environment variables** (for Docker Compose or Kubernetes): only the backend address has an environment form here.

```bash
VL_BACKEND_URL=http://victorialogs:9428
```

The other settings in this profile are the binary defaults. Set `-label-style`, `-metadata-field-mode`, `-emit-structured-metadata` and `-patterns-enabled` as flags or Helm `extraArgs`; `LABEL_STYLE` and `METADATA_FIELD_MODE` do not override the current defaults.

**Grafana datasource** — global single-tenant (no tenant mapping needed):

```yaml
datasources:
  - name: Logs
    type: loki
    url: http://loki-vl-proxy:3100
    jsonData:
      httpHeaderName1: X-Scope-OrgID
    secureJsonData:
      # "0", "fake", and "default" all resolve to VL's built-in default tenant (0:0).
      # Pick whichever your Loki configuration already uses; the proxy treats them identically.
      httpHeaderValue1: "0"
```

**What each flag does and why it matters for Loki compatibility:**

| Flag | Value | Effect |
|---|---|---|
| `-label-style` | `underscores` | Translates `service.name` → `service_name` so Grafana label filters work |
| `-metadata-field-mode` | `translated` | No dotted duplicates in the fields panel; matches real Loki output |
| `-emit-structured-metadata` | `true` | Enables 3-tuple `[ts, line, metadata]` required by Grafana 10+ log details |
| `-patterns-enabled` | `true` | Unlocks the Patterns tab in Logs Drilldown |

Switch `-metadata-field-mode` to `hybrid` if you also need OTel correlation (traces/metrics linked by `service.name`); the proxy then exposes both `service.name` and `service_name` in field APIs.

## Cache (L1 In-Memory)

| Flag | Env | Default | Description |
|---|---|---|---|
| `-cache-ttl` | — | `60s` | Default cache TTL |
| `-cache-max` | — | `10000` | Maximum cache entries |
| `-cache-max-bytes` | — | `268435456` | Maximum in-memory L1 cache size in bytes (256 MiB by default) |
| `-cache-reuse-protection-percent` | — | `0` | Share (percent, `0`-`90`) of the L1 and Tier0 entry and byte budgets kept for entries read again since they were stored (the protected segment of a segmented LRU). Under capacity pressure an entry stored but not read again is evicted first, then the least recently used protected entry; when the protected share is full, its least recently read entry goes back to the unprotected part. A flood of answers read once (a crawler, a sweep over every service) then evicts itself instead of the answers users read again. It never changes a TTL, a key or which answer is served, and it does nothing while the cache is below its budgets: evictions by expiry are the same with any value. `0` (the default) is plain LRU; `20` is the measured recommendation where `loki_vl_proxy_cache_evictions_total{reason="capacity"}` is a real share and evicted entries had hits, or where one-time floods occur. Off by default because no share was at or above plain LRU on every ratio of every measured trace and seed (`20` loses a fraction of a point on some seed of a working-set shift). See [Reuse-aware retention](cache-troubleshooting.md#reuse-aware-retention) for the measured hit ratios |
| `-cache-sizing-signals` | — | `false` | Export the primary cache's sizing signals: `loki_vl_proxy_cache_ghost_hits_total{tier,scenario}` (misses that twice the memory or disk budget, or twice the TTL, would have answered), `loki_vl_proxy_cache_working_set_keys` and `_bytes{window="5m"\|"1h"\|"24h"}`, `loki_vl_proxy_cache_reuse_interval_seconds{layer}`, `loki_vl_proxy_cache_hit_bytes_total{class,tier}` with `loki_vl_proxy_cache_requested_bytes_total{class}` (byte hit ratio per answer class), and `loki_vl_proxy_cache_miss_causes_total{class,cause}` (why lookups missed: `first_seen`, `expired`, `evicted`, `not_replica`, `not_stored`, and `bypassed` for answers a near-now request fetched again). The ghosts, working set and reuse intervals follow a 1-in-16 hash sample of the keys (at most 16384 sampled keys per ghost and for the working set) through a lossy buffer to one goroutine; the byte counters are exact. Costs about 50 ns per request-level lookup (a key hash and two shared counters); never changes what is cached or served. Off by default for that cost; turn it on to size a cache, see [Size the cache](cache-troubleshooting.md#size-the-cache-from-its-eviction-signals) |
| `-cache-demote-on-evict` | — | `false` | With `-disk-cache-path`: when a capacity eviction removes an entry read at least once from L1, keep its L2 copy newest in L2's recency order, or write it to L2 with the TTL it has left when L2 holds none (never a longer TTL; never memory-only, `patterns` or non-owner shadow entries, nor during a purge). Off by default: it raised the hit ratio on Zipf and flood traces but lowered it when the working set moves, where it keeps the old set on disk (see the measured table). Counted by `loki_vl_proxy_cache_demotions_total` |
| `-labels-cache-ttl` | — | `0` (uses `5m`) | Cache TTL for `/labels` and `/label/{name}/values` responses. `0` uses the built-in 5-minute default. The keep-warm loop runs at 75% of this TTL (the built-in 5 minutes when unset). A cache miss queries VictoriaLogs over the full requested `start`–`end` range, so the first response is complete; there is no reduced first scan. |
| `-max-metadata-cache-freshness` | — | `24h` | Loki's `max_metadata_cache_freshness`, applied to every tenant (Loki's option is per tenant). Loki caches `/labels`, `/label/{name}/values` and `/series` results per 24h split and only for splits that end before `now` minus this window, so it reads the last 24h plus the split that straddles the boundary live. A request of the proxy that ends within this window of now refetches a cached answer once it is older than `-recent-tail-refresh-max-staleness` (default `2s`), so streams written in the window appear at once, as in Loki; concurrent identical refetches share one pass. The refetch is answered from the time-bucketed inventory: sealed buckets come from its cache, while the newest minute, the unaligned edges and buckets due for revalidation are read from VictoriaLogs (for `/labels`, the edges and small buckets inside an hour that ended more than an hour ago may be answered by that hour, which the same per-request row count confirms; see [Label inventory](#label-inventory)) (a window under 10 minutes, a `limit`, `-metadata-inventory-parallelism` below 1 and the label-values field-name pass read it directly). Requests ending before the window keep the cached answer, its TTL and its background refresh. Independent of `-recent-tail-refresh-enabled`. `0` keeps the previous caching for every range. Rows that land more than a minute late in an already sealed, non-empty bucket appear after that bucket's revalidation; for a query of stream and field filters only, empty buckets in the window are confirmed on every request by one row count per contiguous run (cheap for `*` and stream filters, but with a field filter it reads the filtered column of every row in the run's range, so it is not free there), so rows written into them with old timestamps appear at once; a bucket stored empty with rows that lack the listed field is not part of a run, so rows that gain the field appear up to the negative TTL late. |
| `-max-stats-cache-freshness` | — | `10m` | Loki's `max_stats_cache_freshness`, applied to every tenant (Loki's option is per tenant): Loki does not cache a volume whose end falls within this window of now. An instant `/index/volume` over at least 10 minutes is summed per VictoriaLogs stats row from UTC-aligned day, hour, 5-minute and minute segments kept in the read cache (memory, disk and the owner peer), so a refresh that moves the window by seconds reads only its moved start and the segments that end within this window of now from VictoriaLogs; the answer is the one a whole-window call gives. Missing segments of one size that follow each other are read by one `stats_query_range` call, at most `-metadata-inventory-parallelism` at a time (`0` there turns the segments off). Requests whose limit VictoriaLogs applies itself (a target made of one stored field), queries that are not row-local, a segment larger than the cache entry size and segment rows of one request beyond `-backend-max-buffered-response-bytes` keep the whole-window call; `volume_range` is not segmented. Kept segments are re-read on the metadata inventory's age schedule over `-labels-cache-ttl`, so rows written later than this window into an older segment appear within that schedule. `0` keeps every segment but the newest minute. |
| `-metadata-max-staleness` | — | `10s` | Bounded staleness for near-now label answers (a documented difference from Loki, which reads its index and never lags). A `/labels` or `/label/{name}/values` request ending within `-max-metadata-cache-freshness` of now, whose cached answer is older than `-recent-tail-refresh-max-staleness`, starts its edge refresh from VictoriaLogs in the background and waits up to `-metadata-edge-refresh-budget` for it. A refresh that finishes in time is the answer. Otherwise the request gets the last answer this replica read for the same tenant, auth scope and window, as long as that read started at most this long ago. Such an answer carries `X-Proxy-Stale-Response: true` and is never kept by the compatibility-edge or multi-tenant caches. The refresh completes in the background (one per cache key, within the background timeout, cancelled at shutdown), and the next request reads its result. Past the bound, or when this replica has no such answer, the request waits for VictoriaLogs as before. Requests ending earlier read settled data and are never stale. `0` disables it. `/series` is not affected (it has no response cache). |
| `-metadata-edge-refresh-budget` | — | `100ms` | How long such a request waits for its edge refresh before it gets the last answer. An idle VictoriaLogs answers in 5-40 ms (exact answers). Under heavy load the edge listing took 0.35-2.6 s; this budget turns those waits into answers bounded by `-metadata-max-staleness`. `0` serves the last answer at once whenever one is within the bound. |
| `-inventory-count-budget` | — | `2s` | How long a label listing waits for one row count that validates a cached label inventory bucket (the count before a bucket is listed, its revalidation count and the batched hour counts) beyond the time a listing of the same scope takes. A count is cut only once it runs longer than the listing it replaces (owner decision 2026-12-09): it waits this budget (the floor) plus the time the scope's last VictoriaLogs listing took (the tenant's when the scope has none yet; with none known, a listing of the scope or tenant already running is waited for and compared with, and with none running the budget alone applies). Past that the count is stopped and the bucket is listed without one: the answer is the same, a count is only a cheaper way to confirm a cached bucket. The scope (tenant, auth scope, query) then starts no count for `-inventory-count-slow-for`. On a large tenant a count reads every row of its window and can take far longer than the listing it validates (under two seconds); without the budget `/labels` waited for it. Counted in `loki_vl_proxy_limit_hits_total{limit="inventory-count-budget",outcome="fallback"}`. `0` waits for every count. |
| `-inventory-count-slow-for` | — | `5m` | How long a scope whose count ran longer than its listing (past `-inventory-count-budget`) lists without counting. Without counts, a cached bucket inside `-max-metadata-cache-freshness` is listed again once its last read is this old, so a stream backfilled into such a bucket appears within this time rather than on the next request (Loki lists it on the next request; a documented difference that only applies while the scope's counts are slow). Uncached and edge pieces, and answers outside the freshness window, are unchanged. `0` marks no scope slow: every count is still cut at the budget. |
| `-drilldown-max-staleness` | — | `5m` | Bounded staleness for Logs Drilldown (a documented difference from Loki, owner-approved). Drilldown asks for windows relative to now, so each visit and refresh misses the response cache. A Drilldown request (`X-Query-Tags: Source=grafana-lokiexplore-app`) to `/labels`, `/label/{name}/values`, `/detected_labels`, `/detected_fields`, instant `/index/volume` or `/index/stats` then reads VictoriaLogs detached and waits up to `-drilldown-answer-budget`. A read that finishes in time is the answer. Otherwise the request gets the last answer of the same view (tenant, auth scope, query, parameters and window length) whose window ends at most this much earlier and whose VictoriaLogs read started at most this long ago, marked `X-Proxy-Stale-Response: true` (body unchanged, never kept by the compatibility-edge or multi-tenant caches), while the read completes in the background and stores the exact answer for the next request. The last answer carries its read start through the memory, disk and peer tiers, so a restarted replica or a peer uses it too. A list request (`/labels`, `/label/{name}/values`, `/detected_labels`, `/detected_fields`) of a window length with no such answer (the time picker moved from 15m to 3h) gets instead the last answer of the longest shorter Grafana range of the same view whose window lies inside its own, within the same bound, with Loki's `warnings` field (`still loading, refresh to see more`): it lists part of the window. Only a replica whose recent reads of the endpoint take at least half the budget (or that has not read it yet) looks them up. A Drilldown chart (metric `query_range`) gets instead the exact answer of its window cut at the newest step its previous exact answer (same view and step) left settled in the caches: that read's start or end, whichever is earlier, minus `-query-range-freshness`, evaluated without any VictoriaLogs call, followed by that previous answer's own points from the cut to its end (kept up to `-drilldown-chart-max-bytes`; never a point after its end, never zero-filled), with Loki's `warnings` field `still loading, refresh to see more` and `X-Proxy-Stale-Response: true`. Its newest point is the previous answer's: about one refresh interval plus the VictoriaLogs read behind it. Without a kept body (answer over the cap) it ends at the cut, 10 to 15 minutes before now at the default `-query-range-freshness` (`10m`). Empty answers, answers read before a delete request of the tenant, historic windows and range volume are never served this way, and volume and index stats never from a shorter range; without a usable last answer the request waits for VictoriaLogs. Per tenant as `drilldown_max_staleness` in `-tenant-limits` / `-tenant-default-limits` (not published). `0` disables it. |
| `-drilldown-answer-budget` | — | `1s` | How long such a Drilldown request waits for its VictoriaLogs read before it gets the last answer (a Drilldown chart: its window cut at the newest settled step). `0` serves the last answer at once whenever one is within the bound. |
| `-drilldown-max-background-refreshes` | — | `16` | Most detached VictoriaLogs reads such requests leave running per replica (one per response cache key; one tenant may hold half, rounded up). A Drilldown chart that finds no room is answered at once from the caches (its cut window plus its previous answer's points, marked stale) and its read waits in a queue for the next free slot: one entry per view, newest first, at most this many entries, dropped once older than the tenant's `-drilldown-max-staleness`, emptied at shutdown (`drilldown_chart_queue`: `queued`, `run`, `dropped_aged`, `dropped_evicted`, `dropped_shutdown`). Any other request that finds no room waits for VictoriaLogs. `0` means no bound. |
| `-drilldown-chart-max-bytes` | — | `262144` | Largest Drilldown chart answer (uncompressed JSON) kept in the chart's record to splice its points after the cut into a later partial answer of the same view. A larger answer is answered up to the cut only. `0` keeps no body. |
| `-labels-cache-warm` | — | `true` | Warm the labels cache for the 1h, 6h, 24h and 7d time-picker presets at startup and keep them warm in the background (every 75% of `-labels-cache-ttl`). Each refresh is a label-name scan of up to 7 days in VictoriaLogs, per replica. Set `false` on replicas that serve no interactive label pickers (batch/API-only replicas, test variants): label requests are still cached and answered, only the proactive scans stop. Each preset is cached under bounds whose end is rounded up to the cache key's bucket, but VictoriaLogs is read only up to the moment of the warm read. |
| `-compat-cache-enabled` | — | `true` | Enable the Tier0 compatibility-edge response cache for safe GET read endpoints |
| `-compat-cache-max-percent` | — | `10` | Additional Tier0 budget as a percent of `-cache-max-bytes` (`0` disables, max `50`); does not reduce primary L1. One Tier0 entry holds at most a tenth of this budget; a larger `query`, `query_range` or `series` answer is kept in primary L1 memory instead (up to a tenth of `-cache-max-bytes`), where it shares L1 with the other cached answers; such an answer stays on the replica that computed it (not on disk, not pushed to peers) |

### Tier0 Compatibility-Edge Cache

Tier0 is a separate in-memory cache instance that reuses the same cache implementation as the deeper L1/L2/L3 stack, but stores only final Loki-shaped response bodies.

- It runs only after tenant validation and route classification.
- It only applies to safe `GET` read endpoints such as `query`, `query_range`, `series`, labels, volume, patterns, and Drilldown metadata endpoints.
- It does not apply to `/tail`, websocket upgrades, writes, deletes, admin/debug paths, or non-JSON responses.
- Its budget is additional to primary L1: `-compat-cache-max-percent=10` adds a separate Tier0 cache sized at 10% of `-cache-max-bytes`; the primary cache keeps its full limit.
- Tenant-map and field-mapping reloads invalidate Tier0 immediately.

### Per-Endpoint TTLs

| Endpoint | TTL |
|---|---|
| `labels`, `label_values` | 5m (`-labels-cache-ttl`) for request windows up to 1h; longer windows scale the TTL up (×3 up to 6h, ×10 up to 24h, ×20 up to 7d), capped at 1h. Background refreshes re-query the same full range and keep the scaled TTL. Requests ending within `-max-metadata-cache-freshness` (default `24h`) of now refetch an entry older than `-recent-tail-refresh-max-staleness` instead of serving it |
| `detected_fields`, `detected_field_values`, `detected_labels` | 90s, scaled for longer request windows the same way, capped at 1h |
| `series` | 30s |
| `patterns` | `100y` (effectively persistent; update-on-write) |
| `query_range`, `query` | 5m final-response cache; requests ending within `-recent-tail-refresh-window` (default `2m`) of now are refetched once the cached entry is older than `-recent-tail-refresh-max-staleness` (default `2s`) |
| `index_stats`, `volume`, `volume_range` | 10s |

These are the near-now TTLs. A request over a settled window may keep its answer longer with `-cache-answer-settled-ttl-<class>` (see [Keeping settled answers longer](#keeping-settled-answers-longer)).

### Shortening the Loki answer TTLs

The TTLs of the table above can be shortened per class, never lengthened: an answer can only become fresher than with the built-in TTLs. A value longer than the built-in TTL, or a negative one, stops the start with an error naming the flag, its variable, the built-in TTL and the settled flag of the class. `0` (the default) keeps the built-in TTL, and so does a value equal to it: TTLs, cache keys and answers are then exactly those of a proxy without the setting. `patterns` is not settable (its TTL keeps mined patterns until they are replaced, it is no freshness bound), nor are the classes that already have their own flags (`-labels-cache-ttl`, `-query-range-*-cache-ttl`, `-parse-risk-probe-cache-ttl`). The flag wins over its variable.

| Flag | Env | Default | Built-in TTL, the longest accepted | What it shortens |
|---|---|---|---|---|
| `-cache-answer-ttl-query-range` | `CACHE_ANSWER_TTL_QUERY_RANGE` | `0` | 5m | `query_range` answers in the Loki answer cache; their multi-tenant merge keeps the shorter of this and its 10s. The split windows and extents keep `-query-range-recent-cache-ttl`, `-query-range-history-cache-ttl` and `-query-range-extent-cache-ttl` |
| `-cache-answer-ttl-query` | `CACHE_ANSWER_TTL_QUERY` | `0` | 5m | instant `query` answers in the Loki answer cache; their multi-tenant merge keeps the shorter of this and its 10s |
| `-cache-answer-ttl-labels` | `CACHE_ANSWER_TTL_LABELS` | `0` | 5m | `labels` answers in the Loki answer cache and their multi-tenant merge; the label handler cache keeps `-labels-cache-ttl` |
| `-cache-answer-ttl-label-values` | `CACHE_ANSWER_TTL_LABEL_VALUES` | `0` | 5m | `label_values` answers in the Loki answer cache and their multi-tenant merge; the label handler cache keeps `-labels-cache-ttl` |
| `-cache-answer-ttl-series` | `CACHE_ANSWER_TTL_SERIES` | `0` | 30s | `series` answers in the Loki answer cache and their multi-tenant merge |
| `-cache-answer-ttl-detected-fields` | `CACHE_ANSWER_TTL_DETECTED_FIELDS` | `0` | 90s | `detected_fields` answers in the Loki answer cache, the read cache (still scaled with the request window, from the shortened base) and the field detection cache |
| `-cache-answer-ttl-detected-field-values` | `CACHE_ANSWER_TTL_DETECTED_FIELD_VALUES` | `0` | 90s | `detected_field_values` answers in the Loki answer cache and the read cache (scaled the same way) |
| `-cache-answer-ttl-detected-labels` | `CACHE_ANSWER_TTL_DETECTED_LABELS` | `0` | 90s | `detected_labels` answers in the Loki answer cache, the read cache (scaled the same way) and the label detection cache (30s, or this when shorter) |
| `-cache-answer-ttl-index-stats` | `CACHE_ANSWER_TTL_INDEX_STATS` | `0` | 10s | `index_stats` answers in the Loki answer cache and the read cache |
| `-cache-answer-ttl-volume` | `CACHE_ANSWER_TTL_VOLUME` | `0` | 10s | `volume` answers in the Loki answer cache and the read cache |
| `-cache-answer-ttl-volume-range` | `CACHE_ANSWER_TTL_VOLUME_RANGE` | `0` | 10s | `volume_range` answers in the Loki answer cache and the read cache |

`loki_vl_proxy_cache_ttl_seconds{class}` shows the TTL each class is stored with, the setting included. A setting bounds the caches its row names and nothing else: a `query_range` answer computed again after its Loki answer cache entry expired can still be assembled from windows and extents kept under their own TTLs.

**Replicas with different settings, disks and restarts.** A cache entry carries its expiry, not its age, so a copy written under a longer TTL (by a peer with another setting, or by this replica's disk tier before a restart with a shorter setting) could otherwise be served past the shorter TTL. Once a class is shortened, its keys in the shared tiers (memory, disk and peers) carry the TTL (`@ttl=<ttl>`), the Loki answer cache key included (the `query`, `query_range` and `series` replies are also kept in the shared tiers under a key derived from it): replicas with the same setting share entries as before, replicas with different settings never serve each other's entries, and after a restart with a new setting the entries the old setting wrote to disk are not read (they expire on their own). Unset, the keys are unchanged. During a rolling restart that changes a setting, the class is therefore cold on the replicas with the new setting until they have answered it once, and replicas on the old setting keep sharing among themselves; rolling back is safe the same way. The memory-only answers a graceful shutdown keeps for the next start (`-cache-shutdown-flush-timeout`) are restored only by a process with the same flag values, settings included. The Loki answer cache's own memory tier is empty after a restart.

**Cost.** A shorter TTL means more VictoriaLogs reads for repeated requests: a repeat inside the TTL makes no VictoriaLogs call, a repeat after it makes the class's usual calls, on every replica that answers it, and a hit on the detected field and label or volume read caches starts a background refresh once a fifth of the shorter TTL has passed (as with the built-in TTL, so with a 2s TTL a hit 0.4s after the store starts one). A TTL under `-disk-cache-min-ttl` or `-peer-write-through-min-ttl` (30s by default) keeps the class's entries in memory only, as the built-in 10s classes already are. Empty label lists keep the negative TTL (max(30s, `-disk-cache-min-ttl`, `-peer-write-through-min-ttl`)) in the multi-tenant merge.

### Keeping settled answers longer

A request is **settled** when its window ended more than the class's boundary before now. Its data no longer changes, apart from rows that arrive late. Loki caches such results and reads only the newest part live. `-cache-answer-settled-ttl-<class>` keeps the answers of settled requests for a longer TTL than near-now answers. `-cache-answer-ttl-<class>` keeps its meaning: the TTL of near-now answers, which can only be shortened.

| Classes | Settled when the window ended more than this before now | Loki's limit |
|---|---|---|
| `query_range`, `query` | `-query-range-freshness` (10m) | `max_cache_freshness_per_query` (10m) |
| `labels`, `label_values`, `series` | `-max-metadata-cache-freshness` (24h) | `max_metadata_cache_freshness` (24h) |
| `index_stats`, `volume`, `volume_range` | `-max-stats-cache-freshness` (10m) | `max_stats_cache_freshness` (10m) |
| `detected_fields`, `detected_field_values`, `detected_labels` | `-query-range-freshness` (10m) | none: Loki computes these on every request, so a settled TTL for these classes is a **proxy extension** |

- The boundary is never less than 10 minutes, and never less than the class's near-now window (`-recent-tail-refresh-window`, or `-max-metadata-cache-freshness` for the label and series classes). A request is never both near-now and settled.
- An instant query is settled by its `time` parameter. A request without an end, or with one that does not parse, is near-now.
- The flag is `-cache-answer-settled-ttl-<class with dashes>`, the variable `CACHE_ANSWER_SETTLED_TTL_<CLASS>`. The flag wins over its variable.
- `0` (the default) keeps the near-now TTL. So does a value equal to the near-now TTL: TTLs, keys and answers are then those of a proxy without the setting.
- The value must be at least the near-now TTL (the built-in TTL, or the shorter `-cache-answer-ttl-<class>`) and at most `168h`. Any other value, a negative one or one that does not parse stops the start with an error naming the flag, its variable and the bound. Go durations take `h`, not `d`: write `168h`.
- **Keep the value at or below the retention of the VictoriaLogs the proxy reads.** 168h is VictoriaLogs' default `-retentionPeriod`. The proxy cannot read the retention, and a longer TTL can serve rows the retention dropped.
- A value above the ceiling stops the start with: `invalid -cache-answer-settled-ttl-volume=169h0m0s (env CACHE_ANSWER_SETTLED_TTL_VOLUME): settled answer cache TTL of volume is 169h0m0s, longer than the ceiling 168h0m0s (VictoriaLogs' default retention): keep it at or below the retention of the VictoriaLogs the proxy reads`. A value below the near-now TTL stops it with: `settled answer cache TTL of series is 20s, shorter than its near-now TTL 30s: a settled answer is kept at least as long as a near-now one (-cache-answer-ttl-series shortens the near-now TTL)`.

**With the near-now flags.** The two flags of a class work together. `-cache-answer-ttl-<class>` sets the TTL of near-now answers and can only shorten it. A longer value is still refused, and the error now names the settled flag of the class, for example: `answer cache TTL of series is 5m0s, longer than the built-in 30s: it can only be shortened, so answers never become staler. To keep answers of settled windows (ended more than -max-metadata-cache-freshness, at least 10m, before now) longer, set -cache-answer-settled-ttl-series (env CACHE_ANSWER_SETTLED_TTL_SERIES)`. `-cache-answer-settled-ttl-<class>` sets the TTL of settled answers and must be at least the near-now TTL, the shortened one included. With `-cache-answer-ttl-series=10s`, a settled series TTL from `10s` to `168h` is accepted.

| Flag | Env | Default | Shortest accepted (built-in near-now TTL) | Longest accepted | Settled after | What it keeps |
|---|---|---|---|---|---|---|
| `-cache-answer-settled-ttl-query-range` | `CACHE_ANSWER_SETTLED_TTL_QUERY_RANGE` | `0` | 5m, or the shorter `-cache-answer-ttl-query-range` | `168h` | `-query-range-freshness` | `query_range` answers in the Loki answer cache (the windows and extents keep their own TTLs) |
| `-cache-answer-settled-ttl-query` | `CACHE_ANSWER_SETTLED_TTL_QUERY` | `0` | 5m, or the shorter `-cache-answer-ttl-query` | `168h` | `-query-range-freshness` | instant `query` answers in the Loki answer cache |
| `-cache-answer-settled-ttl-labels` | `CACHE_ANSWER_SETTLED_TTL_LABELS` | `0` | 5m, or the shorter `-cache-answer-ttl-labels` | `168h` | `-max-metadata-cache-freshness` | `labels` answers in the Loki answer cache (the label handler cache keeps `-labels-cache-ttl`) |
| `-cache-answer-settled-ttl-label-values` | `CACHE_ANSWER_SETTLED_TTL_LABEL_VALUES` | `0` | 5m, or the shorter `-cache-answer-ttl-label-values` | `168h` | `-max-metadata-cache-freshness` | `label_values` answers in the Loki answer cache (the label handler cache keeps `-labels-cache-ttl`) |
| `-cache-answer-settled-ttl-series` | `CACHE_ANSWER_SETTLED_TTL_SERIES` | `0` | 30s, or the shorter `-cache-answer-ttl-series` | `168h` | `-max-metadata-cache-freshness` | `series` answers in the Loki answer cache |
| `-cache-answer-settled-ttl-detected-fields` | `CACHE_ANSWER_SETTLED_TTL_DETECTED_FIELDS` | `0` | 90s, or the shorter `-cache-answer-ttl-detected-fields` | `168h` | `-query-range-freshness` | `detected_fields` answers in the Loki answer cache and the read cache |
| `-cache-answer-settled-ttl-detected-field-values` | `CACHE_ANSWER_SETTLED_TTL_DETECTED_FIELD_VALUES` | `0` | 90s, or the shorter `-cache-answer-ttl-detected-field-values` | `168h` | `-query-range-freshness` | `detected_field_values` answers in the Loki answer cache and the read cache |
| `-cache-answer-settled-ttl-detected-labels` | `CACHE_ANSWER_SETTLED_TTL_DETECTED_LABELS` | `0` | 90s, or the shorter `-cache-answer-ttl-detected-labels` | `168h` | `-query-range-freshness` | `detected_labels` answers in the Loki answer cache and the read cache |
| `-cache-answer-settled-ttl-index-stats` | `CACHE_ANSWER_SETTLED_TTL_INDEX_STATS` | `0` | 10s, or the shorter `-cache-answer-ttl-index-stats` | `168h` | `-max-stats-cache-freshness` | `index_stats` answers in the Loki answer cache and the read cache |
| `-cache-answer-settled-ttl-volume` | `CACHE_ANSWER_SETTLED_TTL_VOLUME` | `0` | 10s, or the shorter `-cache-answer-ttl-volume` | `168h` | `-max-stats-cache-freshness` | `volume` answers in the Loki answer cache and the read cache |
| `-cache-answer-settled-ttl-volume-range` | `CACHE_ANSWER_SETTLED_TTL_VOLUME_RANGE` | `0` | 10s, or the shorter `-cache-answer-ttl-volume-range` | `168h` | `-max-stats-cache-freshness` | `volume_range` answers in the Loki answer cache and the read cache |


**Which caches.** A settled answer is kept for the settled TTL in the Loki answer cache (its `query`, `query_range` and `series` replies also on disk and peers), and in the read cache of the detected field, detected label, index stats and volume classes (the longer of the settled TTL and the window-scaled TTL). A hit on a settled read cache entry starts no background refresh. The multi-tenant merge, the field and label detection caches, the label handler cache (`-labels-cache-ttl`), the `query_range` windows and extents and the Drilldown last answers keep their own TTLs.

**Only complete answers.** An answer shaped by a short VictoriaLogs failure or slowness is kept for the near-now TTL of each cache layer, as without the setting: a partial `query_range` answer (`X-Loki-VL-Partial-Response`, `-query-range-partial-responses`), a `detected_field_values` answer built after its scan ran out of `-drilldown-scan-timeout`, and a `detected_labels` answer whose `level` and `service_name` scan failed. Errors, stale answers, step-adjusted answers and a `detected_fields` answer cut by `-drilldown-scan-timeout` are never stored.

**Staleness.** A row written into a settled window after its boundary appears only after the settled TTL. Such late rows are rare when the log sources ship their entries within the boundary. A source with a longer delay can hide rows for up to the settled TTL. Raise the boundary flag to keep more of the recent past live.

**Keys.** A settled entry's keys in every tier carry `@settled=<ttl>,<boundary>,q<quiet period>,e<generations>,s<scope>`:

- The settled TTL and the boundary. A replica, or a restart, with another setting never serves the entry.
- The key generation of each tenant of the request (see below).
- The delete quiet period (`-cache-answer-settled-delete-quiet-period`, see below).
- A digest of the routing scope. A tenant map, field mapping, label style or backend change makes the tenant's settled entries unreachable.

During a rolling restart that changes the setting, settled requests are cold on the new replicas until they have answered them once.

**Deletes.** Each tenant has an epoch with two values: a key generation, which the settled keys carry, and the time of the last delete. A delete request through the proxy (`/loki/api/v1/delete`) sets a new generation and the delete time for its tenant. The tenant's settled entries, and those of every multi-tenant request that names it, are not read again. For the delete quiet period after the delete (1h by default), the tenant's answers are cached as near-now answers, because VictoriaLogs runs the delete task in the background. The epoch is an entry of the primary cache: on the replica's disk and, with peer write-through, on its owner, where the other replicas read it again within a minute. A replica never goes back to an older epoch it has seen. When the epoch entry is lost (evicted, purged, a restart without disk), the replica sets a new generation: the tenant's settled requests are cold once, never answered from before a delete, and no quiet period starts. A request that names more tenants than `-multi-tenant-max-fanout` is not settled and reads no epoch. What this does not cover:

- Without peer write-through, other replicas do not learn of the delete. Their settled entries live until their TTL.
- A delete made directly in VictoriaLogs is not seen.
- A delete task that runs longer than the quiet period can leave an answer read during the task in the cache for the settled TTL.
- An epoch entry lost during the quiet period, on a replica that restarts or never saw the delete, ends the quiet period early for that replica.

After a delete that must take effect at once on every replica and tier, run `POST /admin/cache/flush?peers=1`.

| Flag | Env | Default | Accepted | Description |
|---|---|---|---|---|
| `-cache-answer-settled-delete-quiet-period` | `CACHE_ANSWER_SETTLED_DELETE_QUIET_PERIOD` | `1h` | `1m` to `168h` | How long after a delete request through the proxy the tenant's answers are cached as near-now answers instead of settled ones. Set it to cover the time a VictoriaLogs delete task runs on your data: an answer read while the task runs can still hold rows the task removes later, and a period shorter than the task can keep such rows for a settled TTL. A longer period costs only reuse: the tenant's settled requests are cached with near-now TTLs for longer after each delete. The lower bound is the interval at which replicas read a tenant's delete epoch again (1m): a shorter period would end before the other replicas know of the delete. The upper bound is the settled TTL ceiling (168h). The period is part of the settled keys, so replicas with another value never serve each other's settled entries. A value outside the range, or one that does not parse, stops the start with an error naming the flag, its variable and the range. Used only while a `-cache-answer-settled-ttl-*` setting is on. |

**Cost.** A settled repeat inside the settled TTL makes no VictoriaLogs call. `loki_vl_proxy_cache_settled_answers_total{endpoint,result}` shows the share of settled requests and their hit ratio ([observability](observability.md#settled-answers)). Classes whose near-now TTL kept them in memory only (under `-disk-cache-min-ttl`) now write settled entries to disk and peers too. Memory and disk stay within their byte budgets: entries leave by capacity when the budgets fill. While a settled TTL is set, a replica reads each active tenant's epoch from the cache once a minute, and writes it once at the tenant's first settled request. Two replicas that meet a new tenant at the same moment can each set a generation: they share none of its settled entries until their next read (one minute). `loki_vl_proxy_cache_ttl_seconds{class="<class>_settled"}` shows each setting. `loki_vl_proxy_request_time_shape_total{end="settled"}` counts the requests that end before `-query-range-freshness`: an upper bound of what a settled TTL can serve (labels and series settle only after `-max-metadata-cache-freshness`).

**Who gains.** Fixed past ranges (dashboards over yesterday, incident links, Explore with absolute times) and repeated drill-downs into the past. Logs Drilldown asks for windows that end at now, so its requests are near-now and gain nothing from a settled TTL (see [Drilldown tuning](drilldown-tuning.md)).

**Replicas, peers and upgrades.** Replicas with the same settings share settled entries through the disk tier and the peers. A replica with another settled TTL, boundary or delete quiet period never reads them: its keys differ. So after an upgrade, or after a change of a setting, settled requests are cold once on each replica that runs the new settings. Near-now keys do not change when only settled settings change. A replica with a shortened `-cache-answer-ttl-query-range`, `-cache-answer-ttl-query` or `-cache-answer-ttl-series` now also fences its Loki answer cache key with `@ttl=<ttl>`, so those classes are cold once after the upgrade on such replicas. To roll back, set the settled flags to `0` (or remove them): the settled entries are no longer read and expire on their own, and near-now answers keep their keys.

**What is not covered.** These caches keep their own TTLs and ignore the settled settings: the multi-tenant merge and the field and label detection caches (they keep their short TTLs, and a later pull request can extend the settled TTL to them), the label handler cache (`-labels-cache-ttl`), the `query_range` windows and extents (`-query-range-history-cache-ttl`, `-query-range-extent-cache-ttl`) and the Drilldown last answers. A settled multi-tenant request is still kept for the settled TTL in the Loki answer cache in front of the merge.

**Example: a dashboard-heavy fleet.** A fleet with a VictoriaLogs retention of 7 days, cache budgets that are mostly unused, and dashboards that show fixed past ranges and incident windows:

```
-cache-answer-settled-ttl-query-range=6h
-cache-answer-settled-ttl-query=6h
-cache-answer-settled-ttl-index-stats=1h
-cache-answer-settled-ttl-volume=1h
-cache-answer-settled-ttl-volume-range=1h
-cache-answer-settled-ttl-series=6h
-cache-answer-settled-ttl-labels=24h
-cache-answer-settled-ttl-label-values=24h
-cache-answer-settled-delete-quiet-period=1h
```

- A past range asked again within 6 hours (a dashboard opened by several people during a working day, an incident review) is answered from the cache with no VictoriaLogs call.
- Labels, label values and series settle only 24 hours after their window ends, so their settled TTL helps only views of earlier days.
- Every value is far below the 7-day retention.
- Memory and disk stay within the budgets. As a rough size: settled entries held = distinct settled requests asked within the TTL x the average answer size. For example 10,000 distinct settled `query_range` answers of 20 KB each hold about 200 MB. This is an illustration, not a measurement. Check `loki_vl_proxy_cache_evictions_total{reason="capacity"}` after the change.
- Keep `-cache-answer-settled-delete-quiet-period` longer than your longest delete task.
- In the same fleet Logs Drilldown gains nothing: its windows end at now. Its byte hit ratios stay where they are. For Drilldown use `-drilldown-max-staleness` ([Drilldown tuning](drilldown-tuning.md)).

## Cache (L2 On-Disk)

| Flag | Env | Default | Description |
|---|---|---|---|
| `-disk-cache-path` | — | — | Path to bbolt DB file (empty = disabled) |
| `-disk-cache-compress` | — | `true` | Compress using the selected codec; false forces raw records |
| `-disk-cache-codec` | — | `s2` | S2, zstd, gzip or raw; new records identify their codec |
| `-disk-cache-flush-bytes` | — | `4194304` | Flush after 4 MiB queued bytes including metadata |
| `-disk-cache-max-buffer-bytes` | — | `16777216` | Bound pending and flushing queue bytes together |
| `-disk-cache-max-entries` | — | `100000` | Persisted L2 entries; evict least recently used |
| `-disk-cache-max-index-bytes` | — | `16777216` | Estimated LRU metadata budget (128 bytes plus key length per entry) |
| `-disk-cache-flush-size` | — | `1000` | Flush write buffer after N entries |
| `-disk-cache-flush-interval` | — | `5s` | Write buffer flush interval |
| `-disk-cache-min-ttl` | — | `30s` | Minimum TTL required before an entry is eligible for L2 disk-cache writes. Empty `/labels` and `/label/{name}/values` answers are cached for max(`30s`, this, `-peer-write-through-min-ttl`), so they still overwrite an older non-empty copy on disk and peers when either minimum is raised (new labels can then take that long to appear after an empty answer) |
| `-disk-cache-max-bytes` | — | `0` | Logical encoded record and key byte cap (`0` disables the byte cap); bbolt retains free pages |
| `-disk-cache-rebuild-readahead` | — | `true` | While the start-up index rebuild runs, read the cache file in file order into the page cache (eight 512 KiB reads at a time, stopped when the rebuild ends, before the listener opens); see [Disk cache: index rebuild](disk-cache.md#index-rebuild) |
| `-cache-shutdown-flush-timeout` | — | `0` | Time budget for the restart hand-over a graceful shutdown writes to the disk cache (`0` writes none); keep it inside `terminationGracePeriodSeconds` |
| `-cache-startup-warm-bytes` | — | `0` | Bytes the start-up warm-up loads into the memory cache from that hand-over, at most half of `-cache-max-bytes` (`0` loads none); also the most memory-only answer bytes the shutdown keeps |
| `-cache-startup-warm-timeout` | — | `120s` | The replica reports ready when the warm-up finishes, or after this timeout, whichever comes first: the longest `/ready` answers 503. The warm-up stops at it with the hottest entries restored. See [Estimating the restore time](disk-cache.md#estimating-the-restore-time) |
| `-cache-startup-peer-restore` | — | `true` | With nothing local to warm from (no hand-over, and a disk cache that held no record at start, such as a new volume, or no disk cache) and a peer cache, the warm-up pulls the entries this replica owns or replicates from its peers instead, within `-cache-startup-warm-bytes` and `-cache-startup-warm-timeout`; so it runs only when `-cache-startup-warm-bytes` is set. See [Restore from peers](disk-cache.md#restore-from-peers) |
| `-cache-startup-peer-restore-concurrency` | — | `4` | Peers that restore streams from at once |
| `-cache-startup-peer-restore-max-bytes-per-second` | — | `67108864` | Most bytes per second the restore reads from all its streams together (64 MiB/s), leaving its node's network to the pods beside it. `0` sets no cap |

See [Disk cache](disk-cache.md) for memory accounting, format upgrades, purge behavior and the restart hand-over.

### Index store

The proxy keeps its own index store next to the disk cache: the label inventory's sealed buckets larger than 64 KiB, which are the values of a high-cardinality stream label such as a pod (about 0.4-0.6 MB an hour at the e2e stack's density). With the store on, the values warm keeps such names too, so a first 24h listing of a learned pod label merges stored hours instead of building every stream of the window.

| Flag | Env | Default | Description |
|------|-----|---------|-------------|
| `-index-store-max-disk-bytes` | — | `1073741824` | Disk budget of the store's own file `<-disk-cache-path>.index` (the disk cache's codec and file mode); `0`, or no `-disk-cache-path`, turns it off |
| `-index-store-memory-bytes` | — | `67108864` | Memory tier of the store; one segment holds at most a tenth of it |
| `-index-store-tenant-max-bytes` | — | `67108864` | Bytes one tenant may take on a replica; a bucket past it takes the read cache's path (a user listing) or is skipped (a warm fill) |
| `-log-order-index-field` | — | empty (off) | Observe an existing numeric sequence field for tied log rows. Requires the index store. Does not reorder responses. |
| `-log-order-metadata` | — | `false` | Group tied entries by categorized metadata. Only complete groups can share validated positions between replicas. |

- **Answers and freshness** are the inventory's: the same buckets, the same row-count revalidation, the edges and the open hour read live.
- **Isolation:** every key carries the tenant scope, the auth fingerprint and the tenant's epoch. Nothing stores a credential.
- **Invalidation:** an admin cache flush purges the store. A delete request through the proxy drops its tenant's segments (and every multi-tenant scope that includes it) by a new epoch, an entry of the store kept on the replica's disk. With peer write-through the epoch also reaches its owner, and every replica rereads it within a minute plus the 30s peer shadow TTL; without write-through other replicas see the delete through the inventory's row-count revalidation, as for the read cache.
- **Peers:** index keys go to the peer cache like read cache keys; the peer routes serve them from the store, so replicas read each other's segments.
- **Restart and upgrades:** segments are read back from disk. The key prefix carries the format version, so another build ignores segments it does not know; after a rollback, newer segments stay unread until their 24h TTL.
- **Disk cache off:** there is no store. Buckets take the read cache's path and the warm skips names over 64 KiB, as before.
- **Disk failures:** a store file that cannot be opened at start (a full or read-only volume, a damaged or foreign file) turns the store off with a warning and `loki_vl_proxy_index_store_unavailable 1`; the proxy starts, the disk cache is unchanged, and listings take the read cache's path. A volume that fills while running goes through the disk cache's own code (the store's file is a disk cache file): its flushes fail with `disk cache flush failed` in the log, and the store is a cache, so a lost write only means a later VictoriaLogs read. The two files together use at most `-disk-cache-max-bytes` plus `-index-store-max-disk-bytes`: set the second to `0` to keep the volume's use at what it was without the store.
- **Metrics:** `loki_vl_proxy_index_store_reads_total{result}`, `loki_vl_proxy_index_store_writes_total{result}`, `loki_vl_proxy_index_store_invalidations_total`, `loki_vl_proxy_index_store_ledger_bytes`, `loki_vl_proxy_index_store_ledger_tenants`, `loki_vl_proxy_index_store_bytes{tier}` (memory, disk), `loki_vl_proxy_index_store_unavailable` (1 when the file could not be opened).
- **Log order observations:** Set `extraArgs.log-order-index-field: "event_seq"` in Helm only when one source assigns unique unsigned decimal numbers per stream and timestamp. Use a simple ASCII field name starting with a letter, without double underscores. Direct buffered log reads of bare selectors qualify when all returned rows share one stored stream and timestamp, there are 2 to 64 rows, and the result is below the request limit. For example, with `-stream-fields=app` and the request header `X-Loki-Response-Encoding-Flags: categorize-labels`, a non-stream `event_seq` can stay in structured metadata. In flat responses it can split a stream into one series per value. Check the client encoding before adding such a field to logs. A cache hit that skips the reader creates no observation. The index stores ordered message hashes under a scoped key and shares its budget with metadata. Treat hashes as sensitive. The counter `loki_vl_proxy_log_order_observations_total` reports `stored`, `matched`, `conflict`, `bypass` or `refused`. A conflict means the observed sequence of message hashes changed, including when a late row appeared. A match cannot certify ingestion order. No extra VictoriaLogs query is issued. This option does not change timestamps, hide fields, reorder results or recover missing order information.
- **Ordering by metadata:** With `-log-order-metadata=true`, buffered bare selectors requested with `X-Loki-Response-Encoding-Flags: categorize-labels` can order a group by the full quoted label text, ascending in either direction. A group needs one stored stream, one timestamp, 2–64 rows, one output stream and identities of at most 128 bytes each (names plus values). No sequence field is required. With an index store, a local or peer permutation is used only after validation against every current row. A miss or invalid permutation triggers a local sort. Within a complete group the proxy removes exact repeats of the full VictoriaLogs row before ordering, even if the group has no sequence field. Different stored fields preserve separate entries even when their displayed messages match. Entries with equal label identities retain their relative fallback order within each group. These groups count as unresolved and never share positions through the index. The counter `loki_vl_proxy_log_order_groups_total` distinguishes `sorted`, `reused` and `unresolved`. The additional `deduplicated` counter counts groups with removed copies and can overlap an ordering outcome. For a full page of 2–64 tied rows with a refill budget and tenant headroom, distinct metadata identities determine the relative order of selected entries locally. This does not establish which entries belong on a truncated page. Such pages neither read nor write shared permutations. Only exact duplicate rows can trigger a second read. The second limit is the smallest of 65, the tenant entry cap if set and the client limit times the configured refill page budget. A budget of zero or one disables this retry. A replacement must include every original row identity and fit the client limit after deduplication. A complete group can remove exact repeats even if the remaining messages share labels and exactly fill the page. A failed or inconclusive read leaves the first page intact. The `refill` and `completed` outcomes count attempts and accepted replacements. Pipelines and streaming are outside this mode.
- **Historical log pages:** `-log-order-history=true` enables metadata ordering and allows one verification read even for a page without duplicates. It is off by default. For a buffered categorized bare selector whose rows share one stored stream and one timestamp, the proxy can select a stable prefix from a complete group. It removes exact copies, orders by full label text and breaks equal-label ties by message text in both directions. This is a local policy. It cannot recover lost ingestion order or identify which chunks an external Loki has published. A different page from Loki is possible. Only distinct validated label permutations can use the shared index. The response cache separates this mode from normal and metadata-only requests. Set `-log-order-history-max-pages` (default 16, or 65 with archive or JSON positions) to bound the single verification request independently of `-label-filter-refill-max-pages`. Zero or one disables this request. A client limit of one allows one row per page equivalent. The tenant entry cap and the group bound of 64 rows plus one overflow check still apply. A full verification response cannot prove completeness. Replicas with different historical budgets use separate response keys. A failed, saturated or inconsistent verification leaves the first page intact, so repeated results are not guaranteed in that case. When an aligned boundary divides a request no longer than one split interval, categorized bare selectors with a limit within the observation cap use the same direct decoder as an unsplit request. This skips fragment reuse for those reads. Cold routing, longer split ranges and pipelines retain their usual routes. The `historical` outcome counts pages selected from a larger complete group.
- **Writer positions for historical pages:** Leave `-log-order-source-field` empty unless the sender already provides a trusted position. For a deployment serving settled data with a single ordered batch per tied group, set `-log-order-history=true` and `-log-order-source-field=event_seq` (Helm `extraArgs`). The field must be present in VL and visible under the same name in structured metadata. It must contain a distinct unsigned 64-bit decimal integer per entry in the same stream and nanosecond, with no signs or leading zeroes. A partition offset is suitable only when one partition supplies the entire group in writer order. The proxy does not observe publication or verify the sender's ordering contract. Active data and independently published batches can differ from Loki.
- For a verified complete group larger than the requested page, the lowest positions qualify for forward reads and the highest for backward reads. The selected rows retain metadata display order. For positions 1, 2 and 10 with identical other labels, backward limit two selects 2 and 10 and displays 10 before 2. Missing, invalid or repeated positions keep the history policy. The source setting adds no backend request beyond history verification and separates response cache keys by field. The `source_selected` and `source_unproven` outcomes count these decisions. The observation-only `-log-order-index-field` never enables selection. The proxy does not insert fields or recover lost positions.
- **Sizing:** size the cache volume for `-disk-cache-max-bytes` plus `-index-store-max-disk-bytes`. The 64 MiB tenant cap holds a 24h warm of about six pod-sized labels (9.6 MB each on the e2e stack) and lets at least 16 tenants at their cap share the 1 GiB budget.
- **Measured** (local bench stack, 2026-11-29, `72d8146ce`, one replica on the host; 7.4 million rows over 26 hours, 323,000 pod values a day; a measurement, not a regenerated figure): a 24h pod listing after the warm 0.28-0.31 s with the store and 0.83-0.88 s without it, a window moved by minutes 0.23-0.28 s against 0.29-0.41 s, a second replica's first listing 0.30-0.31 s against 1.06-1.18 s; Loki 1.10-1.15 s (Loki's answer lists about 9% more pods over the same window, as without the store: its label values listing returns every value of each index file overlapping the window, registry case `profiles/label-endpoints-window-and-data`; see [Real-life scenarios](real-life-scenarios.md#why-loki-lists-more-pods)).

### Historical order evidence

Start with the [order mode comparison](log-order-archives.md#choose-an-order-mode)
and the [first query check](getting-started.md#check-tied-log-entries).
The [generated flag reference](reference/configuration-reference.md#compatibility)
lists CLI names, defaults and Helm keys.

Enable `-log-order-history=true` only for settled data with one known writer
order per stream and timestamp. Use either or both options below. Leave
`-log-order-source-field` empty when using these options. The shadow index
field alone never changes results.

* `-log-order-archive=/etc/proxy/order.jsonl` reads a trusted local export at
  startup. Use the same read-only file and backend scope on all replicas.
  Pair it with `-log-order-archive-sha256` (Helm `extraArgs`) containing 64
  hexadecimal digits from a trusted sender manifest for that backend and
  publication. Supply the manifest independently of the archive mount.
  The proxy hashes the same bytes it indexes, including line endings.
  A missing counterpart, malformed digest or mismatch stops startup even
  when a JSON field is configured. Rotate file and digest together and
  restart all replicas. The digest separates response cache keys.

  At the sender, record the digest of the final export before distribution.
  Keep its backend, tenant scope and publication identifier with the digest
  in the deployment record. Never derive the expected digest from the mounted
  file at proxy startup. A matching digest verifies file identity only.
  It cannot detect a wrong manifest paired with its own file, authenticate
  the sender or reconstruct writes lost before capture.
* `-log-order-json-field=seq` reads an existing top-level JSON key in the
  original message. Each position must be a distinct unsigned 64-bit integer
  or its canonical decimal string. Gaps are allowed. The message stays intact.
* `-log-order-metric-since` optionally sets the earliest event time that
  could carry JSON positions, inclusive, in RFC3339. Requires JSON positions
  without an archive. See [migration guidance](log-order-archives.md#skip-probes-before-positions-existed).

See [Preserving writer order](log-order-archives.md) for collector setup,
rotation, replay protection and the offline archive builder. Categorized
buffered reads with verified positions also support literal line filters
and a single bare JSON parser. A filter may remove entries from a verified
group. A parser can add display labels without changing the source identity.
A single bare `| drop key` can verify a constant metadata field against
the archive before omitting it from the response. The backend must supply
the field. Changing values, conditional drops and combinations with parsers
do not qualify. Other label changes remain outside this path.

For example, `first_over_time({app="api"} | json | unwrap ms [5m]) by (app)`
and the equivalent `last_over_time` can use a pinned archive to resolve a
tie. This requires a single exact stream label matcher, one timestamp
and a distinct verified publication. The archive lists each distinct entry
once. If a sender retries a batch, leave room for every physical row and
one extra row in the read budget. For example, five entries delivered twice
need a budget of at least eleven. The proxy removes identical rows only
on a complete page and verifies the remaining entries against the archive.
Tenant and request limits still apply. With one grouping label, each distinct
value has its own first and last sample. A missing label contributes an
empty label set. Without grouping, the remaining stream labels, metadata
and parsed fields identify each series after removing the unwrapped field. Literal line
filters can precede JSON parsing. The numeric field must be an unambiguous
unsigned decimal integer. Empty steps stay empty. A range whose end was
aligned down can include the following step on the split metric grid.

For settled GET requests grouped by the exact matcher label, the local
cache can share the two numeric values
between matching first and last requests. It stores 16 bytes of values
plus the key and cache overhead. It does not cache raw log messages for
this purpose. Unsupported shapes and failed identity checks keep the
existing evaluator. An unsuccessful verification may cost an extra read.
A backend refusal ends the request.

An archive contains one JSON object per line. Each object lists a complete
group in original forward order after removal of identical repeats. Use
the exact stream labels and structured metadata returned in categorized
results, including derived labels. For example, a sender with two messages
at the same nanosecond could export the following group.

```json
{"tenant":"1","timestamp":"1798190700000000001","stream":{"app":"api","service_name":"api"},"entries":[{"line":"start","metadata":{"detected_level":"unknown"}},{"line":"end","metadata":{"detected_level":"unknown"}}]}
```

Set `tenant` to the effective organization ID. Use the explicit empty string
for the default tenant when tenancy is disabled. It matches only that scope.
Keep each line below 64 KiB and each group within the observation cap of
64 rows. The export size limit is 64 MiB or a smaller configured index
tenant budget. The proxy retains fingerprints in memory. An invalid or
duplicate group prevents startup. Protect the file like the original logs.
This is a local export reader. It does not connect to Kafka.

When the index store is enabled, the first verified read saves one byte
per entry for the forward positions, plus the key and cache overhead. A
later read can reuse the positions from memory, disk or peers. The proxy
still checks the complete current group and its source evidence. A cache
hit cannot restore missing writer information or skip the verification
read. Monitor `loki_vl_proxy_log_order_groups_total` with result values
`verified_stored`, `verified_reused` and `verified_invalid`.

For verified archive and JSON pages, the proxy selects entries in the
requested direction, groups them by full labels and applies the measured
Loki 3.7.10 ordering for that page size. This last step can change the
order from 13 entries onward. It assumes a single publication order.
Recheck the ordering when changing the reference version or query topology.

For a single exact label selector with one archived timestamp in scope,
the proxy can request the complete group and a sentinel in the first
read. The hint covers a single stream label and an optional matching
`service_name`. A second archived timestamp disables the hint. The proxy
still checks the current rows, tenant and complete archive. If the combined
read fills the sentinel or exceeds 64 KiB of buffered rows, it keeps the
original page. More data may be fetched for an outdated hint. Observation
mode and pattern autodetection skip this optimization.

The verification read must have room for one more row than the complete
group. With either option enabled, an omitted `-log-order-history-max-pages`
allows 65 page equivalents. At client limit 1 this can verify 64 rows if
your tenant allows 65. The larger read can increase transfer on small pages.
Set `-log-order-history-max-pages=16` to keep the smaller budget, which
at limit 1 verifies at most 15 rows. Explicit budgets and tenant caps always
apply. A saturated read still falls back.

With `-log-order-history=true` and a trusted `-log-order-json-field` alone,
grouped `first_over_time` and `last_over_time` can verify larger ties in
counted windows. For a stream label, VictoriaLogs checks the exact distinct
position count while selecting the first and last samples. For a parsed
label it groups by writer position first, so a duplicate split between
output labels still invalidates the result. This costs an additional
aggregation when the raw page cannot prove the result. Concurrent first
and last requests sharing the same admission count and grouping can use
one in-flight aggregation. A later count starts a new read, even when
the number of entries has stayed the same.

After verifying more than 128 rows, the proxy can remember the input size
locally for at most one second. A later historical GET with the same scope,
window length and grouping can use that size to bound a fresh aggregation.
VictoriaLogs returns the total with the groups. The proxy checks every
group and independently sums its counts. An extra input row or output group
detects overflow. A changed size or incomplete proof discards the hint and
restarts normal admission, which can add one backend request. A changed
value at the same size is read anew. This hint never stores samples or
writer order and is not shared with disk or peers. Cache bypass, recent
windows and archive reads keep their regular checks.

VictoriaLogs validates the entire flat object while extracting just the
position, value and optional grouping label. This avoids unpacking unrelated
fields. A missing or malformed field, duplicate required key or invalid
object disqualifies the whole reduction. The original evaluator handles
these cases, including conversion errors.
The reduction accepts one stream, compact flat JSON with literal keys,
unsigned decimal positions and values of up to 19 digits, at most 4096
input rows and 64 output groups. It requires space for a sentinel under
manual and tenant limits. An explicit 129-page budget lets the combined
read detect overflow in smaller windows. Duplicate positions, conflicting
labels or incomplete results leave evaluation to the ordinary path.
This feature cannot recover missing writer positions.
For grouped JSON first and last queries, a complete read of a single tied
timestamp can still give an exact sample when every validated numeric value
within each output series is identical. For example, a query grouped by
`lane` can return 10 for one lane and 11 for another when all rows of
each lane agree. Conflicting values in any one lane require fallback. The proxy does not infer a write order or reuse this observation
to order log lines.

For grouped JSON queries with writer positions and a two-part read budget,
the proxy remembers a successful reduction of an oversized partition
locally for at most one second. A repeat can try the aggregate first. It
still counts rows and verifies current positions and values in VictoriaLogs.
If the group now fits, the proxy retries the bounded raw read. This hint
does not store log lines or answers and is never sent to peers.

For grouped JSON range queries, a later tie with missing positions can
be ignored for `first_over_time` only if each affected series has an
earlier verified sample still inside the final window. For `last_over_time`
the later verified sample must already be visible at the first step.
The proxy still checks every row for parse errors and new label values.
If an unverified tie could win, the ordinary evaluator handles the query.

For eligible first and last queries, the answer and first/last pair caches
reuse results for at most one second, even for settled windows. Shorter
configured answer lifetimes still apply. A direct late write can be invisible
during this interval and until VictoriaLogs exposes it. An archive with
additional stream labels can trigger discovery by the first configured stream
field. This hint never proves group size or order. The proxy checks each
timestamp against the complete group before using its positions.

For JSON `first_over_time` and `last_over_time`, an explicit larger budget
can save one backend request. This applies to instant queries with an
archive or a trusted JSON position as the sole source of order, and to
eligible grouped range queries with either source alone. Positions can
restart at each timestamp. Each range step uses the samples in its own
window. Missing or ambiguous positions can require the general evaluator. For example, a count of 94 requires at least 95 page equivalents
for a single read. A budget of 129 can cover two groups of 64 with a
sentinel. The default remains 65. For counted windows the newest timestamp and all
earlier rows each have a separate 64-row cap. For short grouped ranges
without a count, a budget of at least 129 allows the first timestamp
encountered and all other rows to use separate 64-row caps. This can
increase transfer even if the proxy falls back. The count check, tenant, row and
byte limits still apply. A changed count or boundary invalidates the proof.
If the admission count exceeds 128 rows, verification skips the extra
page and lets the ordinary evaluator handle the query. A count alone
never determines which sample wins.
A larger budget also applies to historical log pages and can increase
transfer. Separate reads can share the latest group across overlapping
queries, so compare calls and bytes under your actual concurrency.

Order verification runs on a backend read. A cached final answer can
still predate a late write to VictoriaLogs, even when the stream labels
do not change. For installations that backfill logs, review both
`-cache-answer-ttl-query` and `-cache-answer-settled-ttl-query` for instant
queries. Shorter TTLs reduce the stale interval and increase backend work.
They cannot guarantee immediate visibility.

For a matching group, verify every current row against the archive. If both
sources apply, they must agree. With no archived group the JSON option can
still supply positions. Conflicts, missing evidence and incomplete groups
retain the historical fallback. The proxy only returns entries from VL.
It cannot verify an external publication schedule or recover missing order
from a timestamp. These options add no backend call beyond history mode.

## Cold Storage Backend

Route queries for old data to a separate cold backend (e.g. Victoria Lakehouse or a second VictoriaLogs instance). Queries spanning both hot and cold data are split and merged transparently.

| Flag | Env | Default | Description |
|---|---|---|---|
| `-cold-enabled` | — | `false` | Enable cold storage backend routing |
| `-cold-backend` | — | — | Cold storage backend URL (e.g. `http://lakehouse:9428`) |
| `-cold-boundary` | — | `168h` | Data older than this age is routed to the cold backend (default 7 days) |
| `-cold-overlap` | — | `1h` | Overlap window around the cold boundary — queries spanning the boundary include this overlap on both sides to avoid gaps |
| `-cold-manifest-refresh` | — | `5m` | How often to refresh the cold backend capability manifest |
| `-cold-timeout` | — | `30s` | Timeout for cold backend requests |

```bash
./loki-vl-proxy \
  -backend=http://victorialogs:9428 \
  -cold-enabled \
  -cold-backend=http://lakehouse:9428 \
  -cold-boundary=336h  # 14 days
```

## Query Length Limits

The proxy enforces a maximum query time range, Loki's `max_query_length`, with Loki's default of `721h` (published as `30d1h`).

| Flag | Env | Default | Description |
|---|---|---|---|
| `-default-max-query-length` | — | `721h` | Maximum query time range enforced for all tenants unless overridden by tenant limits. The default is Loki's `max_query_length` default; `0` disables the limit. Uses Go duration syntax (`h`, `m`, `s`; there is no `d` unit), for example `2160h`. |

### Precedence

When multiple limits are configured, the most specific takes effect:

1. **Per-tenant** — `max_query_length` for the tenant in `-tenant-limits` (highest priority)
2. **Tenant defaults** — `max_query_length` in `-tenant-default-limits`
3. **Global flag** — `-default-max-query-length` (`721h`, Loki's default, unless set)
4. **No limit** — when the value that applies is `0`

### Behavior

- Enforced, as in Loki's limits middleware, on `query_range`, `series`, `labels`, label values, `detected_labels` and `index/stats` requests
- `index/volume` rounds its `start` and `end` down to whole seconds before the check, as Loki does, so it reports the length in whole seconds (`721h0m1s`) and runs a range that is over only in its fraction; `index/volume_range` is not length-limited, as in Loki (only its 11,000-point resolution bounds it)
- Independently of this flag, `query_range` requests where `(end - start) / step` exceeds 11,000 (integer division, as in Loki) return HTTP 400 with `exceeded maximum resolution of 11,000 points per time series. Try increasing the value of the step parameter` before any backend call, for log and metric queries alike
- Applied after LogQL offset extraction (the enforced range reflects any `offset` modifier in the query)
- Tenant-limit values accept Loki duration units, including `d`, `w` and `y` (for example `"90d"`); the global flag does not
- Rejected queries return HTTP 400 with Loki's message as a `text/plain` body: `the query time range exceeds the limit (query length: 3h0m0s, limit: 1h)`
- A multi-tenant request is held to the smallest non-zero limit of its tenants
- Matches Loki's `max_query_length` semantics for client compatibility

### Examples

```bash
# Loki's default: ranges up to 721h (30d1h), as with no flag set
loki-vl-proxy -default-max-query-length=721h

# Allow a specific tenant to query further back (tenant limits accept Loki units such as d)
loki-vl-proxy -tenant-limits='{"team-a":{"max_query_length":"90d"}}'

# No global limit (operator manages limits via per-tenant config)
loki-vl-proxy -default-max-query-length=0
```

## Query Range Window Cache

These flags control Loki-compatible `query_range` split/merge execution with per-window cache reuse.

| Flag | Env | Default | Description |
|---|---|---|---|
| `-query-range-windowing` | — | `true` | Enable window split/merge path for log `query_range` |
| `-query-range-split-interval` | — | `1h` | Per-window time span used for split/merge |
| `-query-range-max-parallel` | — | `2` | Static maximum window fetch parallelism (used when adaptive mode is disabled) |
| `-query-range-adaptive-parallel` | — | `true` | Enable adaptive window fetch parallelism |
| `-query-range-adaptive-min-parallel` | — | `2` | Lower bound for adaptive parallelism |
| `-query-range-adaptive-max-parallel` | — | `8` | Upper bound for adaptive parallelism |
| `-query-range-latency-target` | — | `1.5s` | Target backend window fetch latency for safe adaptive increase |
| `-query-range-latency-backoff` | — | `3s` | Backoff threshold; adaptive mode reduces parallelism when EWMA latency exceeds this |
| `-query-range-adaptive-cooldown` | — | `30s` | Minimum interval between adaptive parallelism changes |
| `-query-range-error-backoff-threshold` | — | `0.02` | Backoff threshold for EWMA backend error ratio (0-1) |
| `-query-range-freshness` | — | `10m` | Near-now freshness boundary |
| `-query-range-recent-cache-ttl` | — | `0s` | Cache TTL for windows newer than `now-freshness` (`0s` disables near-now cache) |
| `-query-range-history-cache-ttl` | — | `24h` | Cache TTL for historical windows older than `now-freshness` |
| `-query-range-extent-cache` | — | `true` | Answer the VictoriaLogs `stats_query_range` calls of metric `query_range` requests from buckets read before and ask VictoriaLogs only for the missing ones, like Loki's results-cache extents: a refreshed or moved dashboard window recomputes only its new edge. Buckets newer than `now - -query-range-freshness` are always read; older ones are kept per tenant, query, step and offset in the response cache tiers (memory under `-cache-max-bytes`, the disk tier and the peer fleet when configured) for `-query-range-extent-cache-ttl` from their oldest read. The answers of the window evaluator (ranges longer than the step, counts, bytes and rates over a shorter range, `without` folds, `topk`, `quantile_over_time`, `rate_counter`) are kept the same way per evaluation time (settled steps), so a moved window evaluates only the steps it lacks. Answers are byte for byte those of the uncached path. Complete raw JSON count/rate answers, including untruncated Drilldown volume windows, also reuse settled points; native field histograms retain their own route. Outcomes: `loki_vl_proxy_internal_operation_total{operation="stats_extent_cache"}` and `{operation="query_steps_cache"}`. See [cache troubleshooting](cache-troubleshooting.md) for eligibility/admission reasons and structured decision logs |
| `-query-range-extent-cache-ttl` | — | `1h` | How long kept buckets and settled steps are reused, from their oldest read (Loki's results cache default validity, 1h). A row written later than `-query-range-freshness` after its timestamp into a kept range shows once its entry expires; longer reuses more, shorter shows such rows sooner. `0s` keeps nothing |
| `-parse-risk-probe-cache-ttl` | — | `1h` | How long a window found free of parse-risk lines (and a window's level-presence mask) is remembered, from the check of its oldest part, so a long-running dashboard probes only what is new (default matches `-query-range-extent-cache-ttl`). A line that turns risky (a JSON line with a colliding key, a partial parse) and is written later than `-parse-risk-probe-settle` after its timestamp into a remembered window is seen only when the entry expires; longer means fewer re-probes, shorter shows such lines sooner. Kept in memory only. `0s` remembers nothing: every request probes its whole window |
| `-parse-risk-probe-settle` | — | `5m` | The part of a window newer than now minus this is never remembered by `-parse-risk-probe-cache-ttl` and is probed on every request, so lines that arrive late for recent timestamps are still seen. For the level-presence mask of a `detected_level` chart whose window starts inside the remembered part, that probe runs behind the read: the read uses the remembered mask and its witness re-reads with the full chain when a newer row holds a level field or key the mask leaves out (internal operations `detected_level_presence` and `detected_level_presence_refresh`) |
| `-query-range-prefilter-index-stats` | — | `true` | Use `/select/logsql/hits` preflight to skip empty split windows before expensive log fanout. With `-query-range-span-max` above the split interval (the default), span reads take its place; it runs with `-query-range-span-max=0` and for log queries whose label filter refills rows per window |
| `-query-range-prefilter-min-windows` | — | `8` | Minimum split-window count required before prefilter is enabled |
| `-query-range-span-max` | — | `24h` | Longest time range one VictoriaLogs read covers for several uncached windows of a sparse log query. Where the `/hits` prefilter would run (`-query-range-prefilter-index-stats`, at least `-query-range-prefilter-min-windows` windows) and the lines of the first window show the limit needs more windows than one parallel batch reads, the next uncached windows (up to this range) are read with one `/select/logsql/query` whose limit is the lines still missing, and the `/hits` prefilter is skipped. Every window the read proves complete is kept in the window cache exactly as a read of that window alone keeps it, so moved ranges and other replicas reuse it. Answers are the same as reading window by window and a request never makes more VictoriaLogs calls than with the prefilter: one call per span instead of one per window plus one `/hits` per window, which matters most when each call is slow (a federated or remote select). A span gets `-query-range-window-timeout`; one VictoriaLogs does not answer in time makes the rest of the request read window by window. Queries whose label filter refills rows per window keep window reads. `0s` restores window-by-window reads and the prefilter. See [slow backends](#slow-victorialogs-select) |
| `-query-range-stream-aware-batching` | — | `true` | Reduce parallelism for windows estimated as expensive from prefilter hits. In span mode, which reads no hits estimates, window-by-window batches always use `-query-range-expensive-max-parallel` |
| `-query-range-expensive-hit-threshold` | — | `2000` | Prefilter hit threshold above which a window is treated as expensive |
| `-query-range-expensive-max-parallel` | — | `1` | Maximum parallel fetches for expensive windows |
| `-query-range-align-windows` | — | `true` | Align split windows to fixed interval boundaries for overlap-cache reuse |
| `-query-range-window-timeout` | — | `20s` | Per-window backend timeout budget (`0` disables) |
| `-query-range-partial-responses` | — | `false` | Allow partial `query_range` responses on retryable backend failures |
| `-query-range-background-warm` | — | `true` | Continue warming failed windows in background after a partial response |
| `-query-range-background-warm-max-windows` | — | `24` | Cap background warm fanout after a partial response |
| `-recent-tail-refresh-enabled` | — | `true` | Enable near-now stale-cache bypass for `query_range`, `index/volume`, and `index/volume_range` |
| `-recent-tail-refresh-window` | — | `2m` | Treat requests ending within this window from `now` as near-now |
| `-recent-tail-refresh-max-staleness` | — | `2s` | Maximum acceptable cache age for near-now requests before forcing a fresh backend fetch |

## Drilldown and Metric Stats Controls

| Flag | Env | Default | Description |
|---|---|---|---|
| `-align-queries-with-step` | — | `true` | Move the `start` and `end` of a metric `query_range` request down to a multiple of its `step` before evaluating it, as Loki's query frontend does with `query_range.align_queries_with_step` (`(start_ms / step_ms) * step_ms` for both bounds, recorded in `internal/proxy/testdata/step_align_loki_answers.jsonl.gz`). Loki's flag defaults to `false`; its example configuration and Helm chart set `true`, and a Loki with its defaults floors the start to the step anyway when it splits a metric query by interval (`split_queries_by_interval`, 1h by default). The answer has that Loki's timestamps (with `step=137s` and a start 17s past a multiple of 137, the first sample is 17s before the start) and a refresh that moves the window by less than a step is the same request, served from the response cache and the extent cache. Log queries, instant queries and `/loki/api/v1/index/volume_range` keep their bounds, as in Loki. Unlike Loki, step-less requests, `/loki/api/v1/patterns` and Grafana Logs Drilldown query-split residual chunks keep theirs too. The 11,000-point limit and `max_query_length` are checked on the bounds the client sent, as in Loki. `false` evaluates at the start the client sent (`start+k*step`), the behaviour before this default. Loki has no per-tenant override for it, and neither does the proxy |
| `-range-metric-step-mode` | — | `adaptive` | How a range metric `query_range` gets its step when a read at the requested step passes a bound the proxy sets itself. `adaptive`: the request is served as sent, byte for byte. Only when its answer is the limit error of such a read (the raw rows of a window past the 11,000-bucket bound, or a read past `-backend-max-buffered-response-bytes`, `-manual-range-metric-row-limit`, `-ordered-json-metric-max-bytes`/`-samples`, `-binary-metric-max-operand-bytes` or `-multi-tenant-max-merged-response-bytes`) is it served again at the smallest whole multiple of its step that fits, unless that multiple is more than twice the finest step (in whole milliseconds) that fits, in which case it is answered at that finest step. The answer is Loki's answer at the effective step, with timestamps anchored as Loki anchors a request at that step (its multiples inside the requested range: Loki's step alignment, and the floor its interval splitting applies by default), and Loki's `warnings` field, `step raised from 50ms to 400ms to fit the query limits`. Over 80 s with a `[1h]` window, 50 ms becomes 400 ms, a multiple whose points are also Loki's at 50 ms. 53 ms becomes 360 ms (223 points): no multiple of 53 ms below 19.08 s (5 points) shares a large enough factor with the hour. The step is remembered on the replica for 10 minutes per tenant, credentials, query, step and span. The answer of the effective request is cached under its own key; the warning answer is not cached. `floor`: a step below `-range-metric-min-step` is raised before any read. `off`: the step as sent. Loki's own limits and errors keep their answers. So do instant and log queries, `/index/volume_range` and `/patterns` (their points depend on the step), windows that follow the step (`$__auto`), and a failed read whose cost a coarser step does not lower (raw rows read for another reason than the step, one step's window, the series of a window). When the effective request fails with an error the step does not size (a parser error), that error is the answer. When no coarser step answers, the replica remembers it and serves repeats as sent. Metrics `loki_vl_proxy_step_adjusted_total{endpoint,mode,reason}` and `loki_vl_proxy_step_adjust_factor`, log line `query step adjusted`. Per tenant as `range_metric_step_mode` |
| `-range-metric-min-step` | — | `0` | Floor of the step in `floor` and `adaptive` modes: a smaller step is raised before any read to the smallest multiple of it at or above the floor (53 ms with a 1s floor runs at 1.007 s, on Loki's grid), with Loki's warning `step raised from 50ms to 1s, the minimum step of range metric queries`. `0`: no floor. Per tenant as `range_metric_min_step` |
| `-range-metric-max-step` | — | `0` | Largest step the adaptive mode raises a request to; a request that needs more answers its limit error. `0`: up to the request's range, two points at least. Per tenant as `range_metric_max_step` |
| `-range-metric-step-budget-bytes` | — | `0` | After a read that failed within the bucket bound (a stats bucket read or the window grids of a recurrence), the next read holds at most this share of `-backend-max-buffered-response-bytes` of its buckets. `0`: half |
| `-range-metric-max-points-per-series` | — | `0` | Buckets per series a read is aimed at after a read past the bucket bound read raw rows. `0`: 11,000, the bound itself; lower values pick coarser steps |
| `-drilldown-scan-timeout` | — | `5s` | Per-request timeout for the `detected_fields` / `detected_field/{name}/values` log-scan path. When it runs out, `detected_fields` answers the complete answer of the same window kept earlier, or Logs Drilldown's last answer of the view, served stale (`X-Proxy-Stale-Response`); without one, what the scan found with Loki's `warnings` field (`still loading, refresh to see more`), kept by no cache, never a silent empty list. `0` disables the cap |
| `-exact-parser-series-identity` | — | `false` | Name the series of a metric over `\| json` or `\| logfmt` with the labels those parsers extracted, as Loki does. Loki's series identity is the stream labels plus every extracted label, so `count_over_time({app="x"} \| logfmt [1m])` returns one series per distinct set of parsed values (450 on a 30-stream minute of the e2e generator) where the proxy returns one per stream (30). Turning this on evaluates every such query from rows (bounded by the manual row budget) instead of pushing it down to VictoriaLogs stats, so it costs far more on wide ranges; leave it off unless a dashboard depends on those labels. Captures of `\| regexp` and `\| pattern` are always part of the identity, because the query names them and VictoriaLogs can group by them |
| `-max-stats-query-series` | — | `0` (uses `1000`) | Maximum series a metric query may return (`count_over_time`, `rate`, `bytes_rate`, ...), the proxy's equivalent of Loki's `max_query_series`; `0` uses the built-in default of `1000`, above Loki's default of `500` because the proxy answers faster than Loki (set `500` to match Loki). Sizing: `-backend-max-buffered-response-bytes` (64 MiB by default) holds about 1,500 dense series over 1,000 steps, so 1,000 series over 1,000 steps (about 40 MB) fits; raise it with the cap. Above it the query is rejected with HTTP `400` and Loki's message `maximum number of series (N) reached for a single query`, on range and instant queries alike; the log line for the rejected request names this flag. Grafana Logs Drilldown requests receive a partial result (cut as `-drilldown-series-limit-mode` says, Loki's cut by default) with Loki's `... returning partial results` warning instead, as Loki does for that client (see [Fixed Execution Limits](#fixed-execution-limits)) |
| `-drilldown-series-limit-mode` | — | `loki` | How a Logs Drilldown range answer over `-max-stats-query-series` (or the tenant's `max_query_series`) is cut; both modes carry Loki's partial-result warning. `loki` answers as Loki does: the series its evaluation meets first, every one ending at the step where the first series past the limit appears (a breakdown whose series all start at once shows one step). `busiest` keeps the busiest series over the whole range. Instant answers keep the busiest series in both modes |
| `-drilldown-series-limit-split-interval` | — | `1h` | In `-drilldown-series-limit-mode=loki`, the split interval of Loki's query frontend (Loki's `split_queries_by_interval`): a Drilldown range request splits at the multiples of the interval strictly inside it (a step on a boundary starts the later split) and each split is cut on its own, at the step where the series met so far in the split pass the limit; the splits are concatenated and not limited again. `0` cuts the request as one split. Per tenant: `split_queries_by_interval` |
| `-drilldown-series-limit-instant-split-interval` | — | `1h` | In `-drilldown-series-limit-mode=loki`, Loki's `split_instant_metric_queries_by_interval`: a Drilldown instant answer over the limit whose range is longer keeps the limit's busiest series without the partial-result warning, as deployed Loki's split instant answer does. `0` always warns. Per tenant: `split_instant_metric_queries_by_interval` |
| `-stats-query-range-concurrency` | — | `0` (uses `6`) | Maximum concurrent `stats_query_range` calls to VictoriaLogs. `0` uses the built-in default of `6`: a Drilldown Fields tab of up to six fields answers every chart at once. |
| `-stats-query-range-inter-query-delay-ms` | — | `200` | Minimum pause in ms between consecutive individual `stats_query_range` calls; the concurrency slot is held for this long after each call. `0` disables |
| `-drilldown-burst-window-ms` | — | `50` | Window in ms for coalescing concurrent Drilldown Fields per-field count queries into one fused VictoriaLogs call. `0` disables the coalescer |
| `-drilldown-burst-max-fields` | — | `30` | Maximum fields per coalesced burst call; further fields form another call |
| `-drilldown-field-batch-window-ms` | — | `100` | Deprecated, no effect: Logs Drilldown field breakdowns are answered exactly, one `stats_query_range` call each. Accepted so existing command lines keep working |
| `-drilldown-field-batch-max-fields` | — | `6` | Deprecated, no effect (see `-drilldown-field-batch-window-ms`) |
| `-drilldown-max-stats-buckets` | — | `120` | Deprecated, no effect: Logs Drilldown breakdowns are answered on the requested step, as Loki answers them. Accepted so existing command lines keep working |

### Loki-Aligned Defaults

- `split-interval=1h` mirrors the common Loki split-by-interval setup.
- `freshness=10m` keeps the latest time range uncached by default, matching typical Loki freshness posture.
- bounded `max-parallel=2` protects VictoriaLogs from fanout bursts while still reducing latency for long ranges.
- `history-cache-ttl=24h` keeps older windows warm for repeated drilldowns and expanded-range queries.
- adaptive mode (`min=2`, `max=8`) raises parallelism only when EWMA latency/error remain healthy and backs off quickly when backend pressure rises.

### Cache Sizing Guidance

Use this approximation for disk planning:

`required_bytes ~= unique_window_keys_per_day * avg_compressed_window_bytes * ttl_days`

From in-repo sizing tests (`internal/cache/sizing_test.go`), a practical compressed average is around `56 KiB` per entry, which yields:

- `1 GiB` -> about `18k` cached windows
- `10 GiB` -> about `189k` cached windows
- `50 GiB` -> about `948k` cached windows

Set `-disk-cache-max-bytes` when you want deterministic upper bounds instead of relying only on PVC limits.

### Practical Tuning Profiles

| Profile | Suggested Settings | When to Use |
|---|---|---|
| Conservative | `adaptive-max=4`, `latency-target=2s`, `latency-backoff=4s`, `history-ttl=24h` | Shared VictoriaLogs clusters with strict backend protection goals |
| Balanced (default) | `adaptive-max=8`, `latency-target=1.5s`, `latency-backoff=3s`, `history-ttl=24h` | Most Grafana + Drilldown workloads |
| Aggressive | `adaptive-max=12`, `latency-target=1s`, `latency-backoff=2s`, `history-ttl=72h` + larger disk cache | Large repeated long-range analytics where backend headroom is proven |

### Tuning Visibility Metrics

Use these metrics to tune safely:

- `loki_vl_proxy_window_adaptive_parallel_current` (gauge)
- `loki_vl_proxy_window_adaptive_latency_ewma_seconds` (gauge)
- `loki_vl_proxy_window_adaptive_error_ewma` (gauge)
- `loki_vl_proxy_window_cache_hit_total`, `loki_vl_proxy_window_cache_miss_total` (counters)
- `loki_vl_proxy_window_fetch_seconds` and `loki_vl_proxy_window_merge_seconds` (histograms)
- `loki_vl_proxy_window_prefilter_attempt_total`, `loki_vl_proxy_window_prefilter_error_total` (counters)
- `loki_vl_proxy_window_prefilter_kept_total`, `loki_vl_proxy_window_prefilter_skipped_total` (counters)
- `loki_vl_proxy_window_prefilter_duration_seconds` (histogram)
- `loki_vl_proxy_window_span_read_total`, `loki_vl_proxy_window_span_complete_total`, `loki_vl_proxy_window_span_unproven_total` (counters): span reads (`-query-range-span-max`), the windows they answered in full and kept, and the windows past the row where a span reached its limit (read on their own next)

Recommended loop:

1. Increase `-query-range-adaptive-max-parallel` only if latency EWMA stays below target and error EWMA stays near zero during peak load.
2. Increase `-query-range-history-cache-ttl` only if disk utilization and cache hit ratio justify it.
3. Set `-disk-cache-max-bytes` before increasing TTL windows beyond 24h.

### Slow VictoriaLogs select

When every VictoriaLogs call is slow but VictoriaLogs is not loaded (a federated or remote `vlselect`, a few seconds per
call), the number of calls one log query makes, and how many of them must wait for each other, sets its time. With the
1h split a log query is up to one call per hour of its range. The latency EWMA then stays above
`-query-range-latency-backoff`, so windows are read `-query-range-adaptive-min-parallel` at a time.

- `-query-range-span-max` (default `24h`) reads the uncached windows of a sparse log query with one call per span
  instead of one per window, and skips the `/hits` prefilter, on ranges of at least `-query-range-prefilter-min-windows`
  windows: the first window, then one call per span of up to this range.
  Shorter ranges keep window reads. Dense queries, whose first windows hold the limit, keep reading window
  by window. Raising it to `168h` makes a sparse 7-day query two calls; each call then scans up to that range, and a
  span VictoriaLogs does not answer in time (`-query-range-window-timeout`, VictoriaLogs' `-search.maxQueryDuration`)
  makes the rest of the request read window by window.
- With `-query-range-span-max=0` (window-by-window reads), `-query-range-prefilter-index-stats=false` removes one `/hits`
  call per window; `-query-range-split-interval=24h` cuts the windows (and the window-cache granularity) to days.
- `-query-range-latency-target` and `-query-range-latency-backoff` above the backend's normal latency let the adaptive
  parallelism grow instead of staying at its minimum.

`loki_vl_proxy_window_span_read_total` counts the span reads and `loki_vl_proxy_window_fetch_seconds` shows the
per-call latency.

### Metadata vs Live Query Freshness

The proxy keeps faster-changing paths conservative and slower-changing metadata slightly warmer:

- `query` and `query_range` stay on short TTLs so new log lines remain visible quickly
- `labels`, `label_values`, `series`, `patterns`, `detected_fields`, and `detected_labels` can cache longer because they change more slowly and are more expensive to rebuild
- Drilldown now prefers native VictoriaLogs metadata (`field_names`, `field_values`, `streams`) where possible, which reduces the amount of raw log rescanning needed on cache misses


## Multitenancy

Tenancy is off by default: `X-Scope-OrgID` is ignored and everyone reads VictoriaLogs account `0:0`, as Loki with `auth_enabled: false`. Setups, defaults, resolution rules, the tenant map format and Grafana data source examples are in [Tenancy and authentication](tenancy-and-auth.md); the flags are:

| Flag | Env | Default | Description |
|---|---|---|---|
| `-tenant-label` | `TENANT_LABEL` | `""` | VL field name for label-based tenant routing. When set, an unmapped `X-Scope-OrgID` (other than the default-tenant aliases, an empty org and `*`, which are rejected with `403` unless `-tenant.allow-global` is set) is sent as a VictoriaLogs `extra_stream_filters` constraint `{"<tenant-label>":"<orgID>"}` instead of `AccountID`/`ProjectID` headers; request parameters cannot override it. The field must be a VictoriaLogs **stream field** (part of `_stream_fields`). Use when all data is under the VL default tenant (0:0). Explicit `tenant-map` entries take priority. |
| `-tenant-map` | `TENANT_MAP` | — | JSON object mapping each `X-Scope-OrgID` string to `{"account_id": "<n>", "project_id": "<n>"}`; turns tenancy on |
| `-tenant-map-file` | `TENANT_MAP_FILE` | `""` | Path to a YAML or JSON file mapping Loki `X-Scope-OrgID` strings to VictoriaLogs `AccountID`/`ProjectID`. Reloaded on SIGHUP and automatically when the file changes (see `-tenant-map-reload-interval`). Suitable for Kubernetes ConfigMap volumes. File entries override `-tenant-map` inline entries for the same key. |
| `-tenant-map-reload-interval` | *(flag only)* | `30s` | How often to poll `-tenant-map-file` for mtime changes. Set to `0` to disable polling (SIGHUP-only reload). |
| `-tenant-limits-allow-publish` | `TENANT_LIMITS_ALLOW_PUBLISH` | built-in allowlist | Comma-separated limit fields exposed on `/config/tenant/v1/limits` and `/loki/api/v1/drilldown-limits` |
| `-tenant-default-limits` | `TENANT_DEFAULT_LIMITS` | — | JSON map of Loki limits for every tenant, enforced and published; see [Published tenant limits](#published-tenant-limits-compatibility-surface) |
| `-tenant-limits` | `TENANT_LIMITS` | — | JSON map of per-tenant Loki limits keyed by `X-Scope-OrgID`, above `-tenant-default-limits`; enforced and published. Needs tenancy on: with tenancy off the proxy refuses to start |
| `-auth.enabled` | — | `false` | Require `X-Scope-OrgID` on query requests; a missing header returns `401`. The header value is not authenticated |
| `-require-tenant-header` | — | `false` | Reject requests missing `X-Scope-OrgID` with `401`, independent of `-auth.enabled` |
| `-tenant.allow-global` | — | `false` | Allow an unmapped `X-Scope-OrgID: *` to bypass tenant scoping and use the backend default tenant. In `-tenant-label` mode, or with `-tenant.numeric-passthrough=false`, it also admits an unmapped default alias (`0`, `fake`, `default`) or a missing org without the tenant filter or a tenant-map entry. Without it, those return `403`; an explicit `"*"` tenant-map entry always takes precedence |
| `-tenant.numeric-passthrough` | — | `false` (left unset next to another tenant setting: on) | `true` turns tenancy on by itself. Route an `X-Scope-OrgID` that is a canonical decimal number (`7`, not `007`) to the VictoriaLogs account of that number. `false` is strict routing: only orgs in the tenant map are routed, every other numeric org gets `403`, and the aliases `0`, `fake`, `default` and a missing org are refused like `*` unless `-tenant.allow-global=true` or the tenant map lists them. Has no effect with `-tenant-label`; see [Numeric tenants](tenancy-and-auth.md#numeric-tenants-and-strict-routing) |
| `-forward-tenant-header` | `FORWARD_TENANT_HEADER` | `true` | When `false`, suppresses X-Scope-OrgID header forwarding to the backend |

Tenant resolution order, numeric and strict routing, multi-tenant `a|b` queries, the tenant map file format and Grafana data source examples: see [Tenancy and authentication](tenancy-and-auth.md#6-resolution-details).

### Hot Reload

Tenant mappings and field mappings can be reloaded without restart via SIGHUP:
```bash
kill -HUP $(pidof loki-vl-proxy)
```

A tenant-map reload also drops the stream label names the proxy lists per tenant (the names a query after a parser reads from the stream), so a remapped org lists them again under its new VictoriaLogs tenant.

### Published Tenant Limits Compatibility Surface

The proxy also exposes tenant-limit compatibility endpoints for Grafana and Logs Drilldown bootstrap:

- `GET /config/tenant/v1/limits` returns YAML
- `GET /loki/api/v1/drilldown-limits` returns JSON

Both publish the tenant's own limits, and the Loki query limits among them are the values its queries run under: one resolver serves enforcement and publishing. Each value resolves, highest first:

1. the tenant's entry in `-tenant-limits` (keyed by `X-Scope-OrgID`)
2. `-tenant-default-limits`
3. the proxy flag
4. Loki's default (v3.7.7), or the proxy's own where the table below lists a different one (`max_query_series` is 1000)

| Loki limit | Flag | Loki default / proxy default | Enforcement |
|---|---|---|---|
| `max_query_series` | `-max-stats-query-series` | `500` / `1000` | every metric route, range and instant: `400` `maximum number of series (N) reached for a single query; ...`, or for Logs Drilldown N series with Loki's partial-result warning, chosen by `-drilldown-series-limit-mode` |
| `max_entries_limit_per_query` | `-max-entries-limit-per-query` | `5000` / `10000` | log queries: `400` `max entries limit per query exceeded, limit > max_entries_limit_per_query (L > N)` (`-max-entries-limit-per-query-cap` lowers the limit instead); `0` is unlimited |
| `max_query_length` | `-default-max-query-length` | `721h` / `721h` | query_range, series, labels, label values, detected labels, index stats: `400` `the query time range exceeds the limit (query length: X, limit: Y)` |
| `max_query_lookback` | — | `0` / `0` | the same requests (an instant query only when it is a metric query, as Loki's frontend sends instant log queries past its limits): a start before now - lookback is moved to it; a request ending before it is answered empty without running |
| `max_query_range` | — | `0` / `0` | metric queries: `400` `[interval] value exceeds limit: [R] > [M]` for a longer range selector |
| `query_timeout` | `-backend-timeout` | `1m` / `2m` | set in a tenant limit, the requests Loki bounds by it (query, query_range, series, labels, label values, index stats, volume) run under it, never a live tail (`504` when it expires); it may not exceed `-backend-timeout`, which still bounds each VictoriaLogs call. Without one, `-backend-timeout` is the published value |
| `split_queries_by_interval` | `-drilldown-series-limit-split-interval` | `1h` / `1h` | a Logs Drilldown range answer over `max_query_series` in the Loki mode is cut per split of this interval, as Loki's query frontend cuts it |
| `split_instant_metric_queries_by_interval` | `-drilldown-series-limit-instant-split-interval` | `1h` / `1h` | a Logs Drilldown instant answer over `max_query_series` with a longer range carries no partial-result warning, as Loki's split instant answer |

A request for several tenants (`X-Scope-OrgID: a|b`) is held to them combined as Loki combines them: the smallest `max_query_series`, and the smallest non-zero value of every other limit. For `query_timeout`, a tenant without an override counts with `-backend-timeout`, so `a|b` runs under the smaller of the two as a whole-request deadline. `/loki/api/v1/drilldown-limits` publishes those combined limits for such a header (Loki answers it `401`, which would leave a multi-tenant Drilldown without its bootstrap); `/config/tenant/v1/limits` answers it with Loki's `401 multiple org IDs present`.

`max_query_bytes_read`, `max_querier_bytes_read` and `volume_max_series` are published at Loki's disabled or default value (`0B`, `0B`, `1000`): VictoriaLogs reports no bytes read before a query runs, and the volume endpoints bound their answer by the request `limit`. Overriding them is rejected at startup, since nothing would apply the published value. The other published fields (`discover_log_levels`, `discover_service_name`, `log_level_fields`, `retention_period`, `otlp_config`, ...) are published as configured; they describe the deployment and do not change how the proxy derives `service_name` or `detected_level`. Label values requests are capped at the `-max-entries-limit-per-query` flag value, a proxy protection Loki does not have, whatever a tenant's `max_entries_limit_per_query`.

Proxy limits are also settable per tenant in the same maps: `label_values_max_response_bytes` overrides `-label-values-max-response-bytes` (see [Fixed Execution Limits](#fixed-execution-limits)). Loki has no per-tenant equivalent (its bound is the querier's `grpc_server_max_send_msg_size`), so it is enforced but never published; a multi-tenant label values request fans out per tenant, and each tenant's read is bounded by that tenant's value. The sample and point bounds of the proxy's own metric evaluation are set per tenant the same way, enforced and never published: `binary_metric_max_operand_samples`, `binary_metric_max_output_samples` and `metric_eval_max_points` override `-binary-metric-max-operand-samples`, `-binary-metric-max-output-samples` and `-metric-eval-max-points`; a multi-tenant request is held to the smallest value of its tenants.

The step layer is settable per tenant the same way: `range_metric_step_mode` (`"off"`, `"floor"` or `"adaptive"`), `range_metric_min_step` and `range_metric_max_step` (Loki durations) override `-range-metric-step-mode`, `-range-metric-min-step` and `-range-metric-max-step`. Loki has no such limit, so they are never published. A multi-tenant request takes the lowest mode (`off` < `floor` < `adaptive`), the highest floor and the lowest ceiling of its tenants.

Invalid values are rejected at startup with a message naming the tenant and the field: `max_query_series` must be a positive integer, `max_entries_limit_per_query` `0` or positive, durations Loki duration strings (`"5m"`, `"30d1h"`, `"0s"`), `query_timeout` positive and not above `-backend-timeout`, `label_values_max_response_bytes` a positive number of bytes, `binary_metric_max_operand_samples`, `binary_metric_max_output_samples` and `metric_eval_max_points` positive integers.

```bash
# Every tenant: Loki's defaults for series and entries; team-a gets more series and a 7-day lookback
loki-vl-proxy \
  -tenant-default-limits='{"max_entries_limit_per_query":5000,"query_timeout":"1m"}' \
  -tenant-limits='{"team-a":{"max_query_series":2000,"max_query_lookback":"7d"}}'
```

Operational notes:

- published fields are filtered by `-tenant-limits-allow-publish`
- `X-Scope-OrgID` omitted on these endpoints publishes the limits of the default tenant
- an empty `retention_stream` is left out of the payload, as Loki does

## OTLP Telemetry

| Flag | Env | Default | Description |
|---|---|---|---|
| `-otlp-traces-endpoint` | — | — | Full OTLP/HTTP JSON URL for [request traces](observability.md#request-traces-and-log-correlation). Empty disables tracing |
| `-otlp-traces-rate` | — | `10` | Maximum sampled requests per second per replica (0–1000). Zero keeps log IDs only when a trace endpoint is configured |
| `-otlp-endpoint` | `OTLP_ENDPOINT` | — | OTLP HTTP endpoint for proxy metrics |
| `-otlp-interval` | — | `30s` | Push interval |
| `-otlp-compression` | `OTLP_COMPRESSION` | `none` | `none`, `gzip`, `zstd` |
| `-otlp-headers` | `OTLP_HEADERS` | — | Comma-separated OTLP HTTP headers in `key=value` form |
| `-otlp-timeout` | — | `10s` | HTTP request timeout |
| `-otlp-tls-skip-verify` | — | `false` | Skip TLS verification |
| `-otel-service-name` | `OTEL_SERVICE_NAME` | `loki-vl-proxy` | `service.name` resource metadata for OTLP metrics/logs (not duplicated per JSON log line) |
| `-otel-service-namespace` | `OTEL_SERVICE_NAMESPACE` | — | `service.namespace` resource metadata for OTLP metrics/logs (not duplicated per JSON log line) |
| `-otel-service-instance-id` | `OTEL_SERVICE_INSTANCE_ID` | — | `service.instance.id` resource metadata for OTLP metrics/logs (not duplicated per JSON log line) |
| `-deployment-environment` | `DEPLOYMENT_ENVIRONMENT` | — | `deployment.environment.name` resource metadata for OTLP metrics/logs (not duplicated per JSON log line) |

## Go Runtime Tuning

| Flag | Env | Default | Description |
|---|---|---|---|
| `-go-mem-limit` | — | `0` | Explicit `GOMEMLIMIT` in bytes. Overrides `-go-mem-limit-percent` when set (`0` = disabled) |
| `-go-mem-limit-percent` | — | `85` | `GOMEMLIMIT` as a percentage of the detected container memory limit (from `/proc` cgroup). Ignored when `-go-mem-limit` is set |
| `-go-gc-percent` | — | `200` | `GOGC` target percentage. The proxy default (`200`) halves GC frequency versus Go's built-in default of `100`, trading higher peak RSS for lower GC CPU. Set `-1` to disable GC target entirely |

See [Performance — Go Runtime Tuning](performance.md#go-runtime-tuning) for guidance on sizing these for your deployment.

## HTTP Hardening

| Flag | Env | Default | Description |
|---|---|---|---|
| `-http-read-timeout` | — | `30s` | Server read timeout |
| `-http-read-header-timeout` | — | `10s` | Server read header timeout |
| `-http-write-timeout` | — | `120s` | Server write timeout; with `-structured-metadata-series-identity` also the lifetime of a streamed answer: written by this long after the request started (or the request's deadline when earlier), at a minimum pace of `-backend-max-buffered-response-bytes` per this duration with an eighth of it as slack, or cut off (the client reads a body that never parses); `0` with no request deadline streams no answer (refused past the bound as before). Size it so the largest answer you stream fits: about answer bytes ÷ (this value − read time) of client throughput |
| `-http-idle-timeout` | — | `120s` | Server idle timeout |
| `-http-max-header-bytes` | — | `1MB` | Maximum header size |
| `-http-max-body-bytes` | — | `10MB` | Maximum request body size |
| `-http-conn-max-age` | — | `10m` | Maximum lifetime for downstream HTTP/1.x keepalive connections |
| `-http-conn-max-age-jitter` | — | `2m` | Jitter applied to downstream connection age rotation |
| `-http-conn-max-requests` | — | `256` | Maximum requests per keepalive connection |
| `-http-conn-overload-max-age` | — | `90s` | Shorter connection lifetime during backpressure |
| `-delete-api-enabled` | — | `false` | Register `/loki/api/v1/delete` and run Loki's delete requests as VictoriaLogs delete tasks (VictoriaLogs needs `-delete.enable`; see [Security](security.md#3-delete-api)). When `false`, every method on the path answers `404` with `404 page not found`, as Loki does when deletion is disabled (its default: compactor retention off). Requires `-delete-api-auth-token`: every delete request must carry it (`X-Delete-Token` or `Authorization: Bearer`), and the proxy refuses to start without it |
| `-delete-tombstones` | — | `true` | With `-delete-api-enabled`, hide the rows of a running VictoriaLogs delete task from the tenant's reads at once, as Loki filters them out of its reads while the request is pending (from at once to its querier's cache refresh, five minutes by default): every read of rows of a `query`, `query_range` or `tail` request (`query`, `stats_query`, `stats_query_range`, `hits`, tail) carries the task's filter negated in `extra_filters` until the task has ended on every vlstorage node (`/delete/active_tasks` no longer lists it); the row scans and field listings of `detected_fields` and `detected_field/{name}/values` carry them too; `index/volume`, `index/stats`, `patterns` and `detected_labels`, which Loki answers without its delete requests, carry none. A delete through the proxy is hidden on this replica at once and on every peer of the peer cache within a push; VictoriaLogs' task list is read every `-delete-tombstone-sync-interval`, so a replica that missed the push, a restarted one and a task submitted to VictoriaLogs directly follow. The tenant's cache identity carries its delete generation and active tasks, so answers cached before the delete are not read again |
| `-delete-tombstone-sync-interval` | — | `1m` | How often a replica reads VictoriaLogs' active delete tasks to add the tasks it does not hold and retire the ones that ended; also once at startup, which readiness waits up to 30s for. Negative: never |
| `-delete-tombstone-max-age` | — | `168h` | How long a tombstone is kept when its task is never seen to end (the task list could not be read for that long); a safety net, not the normal end. At least `1h` |
| `-max-delete-tasks-per-tenant` | — | `0` | Running VictoriaLogs delete tasks of one tenant a delete request through the proxy may add to (with `-delete-api-enabled` and `-delete-tombstones`): the tenant's tombstones this replica holds, the new task included; each is one `extra_filters` value on every read of rows of the tenant's `query`, `query_range` and `tail` requests while it runs. `0` (the default) is no bound, as Loki accepts any number of delete requests; past a set bound a request answers HTTP 400 `limit reached while evaluating the query` through the limit resolver and starts no task; tasks VictoriaLogs lists are held whatever their number; with `-delete-tombstones=false` there is no bound |
| `-delete-api-auth-token` | `DELETE_API_AUTH_TOKEN` | — | The delete API's own token, required by `-delete-api-enabled`. Read from `X-Delete-Token` or `Authorization: Bearer` (constant-time compare), removed before the request is handled, never forwarded to VictoriaLogs or logged. Separate from `-server.admin-auth-token`: the admin token does not open deletes, and the admin listener is unaffected. Also `-delete-api-auth-token-file` or `DELETE_API_AUTH_TOKEN`. Helm: `deleteAuth.existingSecret` |

## Grafana Compatibility

| Flag | Env | Default | Description |
|---|---|---|---|
| `-max-lines` | — | `100` | Entries of a range log query that sends no `limit`, Loki's default of 100 (Grafana always sends its Max lines as the limit). A tenant's lower `max_entries_limit_per_query` caps it |
| `-manual-range-metric-row-limit` | — | `1000000` | Maximum rows fetched per proxy-side range-metric evaluation (`rate`, `count_over_time`, etc.): raw log rows, or stats rows (one per non-empty step bucket and series) on the window stats path. Exceeding it rejects the query with HTTP `500` (`manual range metric row limit exceeded ... increase -manual-range-metric-row-limit`) instead of returning truncated results. On the window stats path the limit bounds each bucket grid separately (at most one row per step and series), not their sum. For pipe-free selectors over at least `-backend-heavy-query-min-range`, a one-row count runs first and rejects the query before any log line is fetched. `count_over_time`, `rate`, `bytes_over_time` and `bytes_rate` normally avoid raw rows by summing `stats_query_range` buckets of `gcd(step, range)` (one bucket per step when the range is shorter than the step). When that grid would need more than 11,000 buckets, and for every `topk`/`bottomk` input, they instead read one window-sized seed bucket and two step-sized bucket grids from a streamed VictoriaLogs stats pipe and derive each window exactly; `topk`/`bottomk` then rank every series at each step. Raw rows remain the fallback only when the bucket is below 1 ms. The encoded range-metric response is capped at 64 MiB (HTTP `500` naming `-backend-max-buffered-response-bytes` above it), and Loki's 11,000-points-per-series limit bounds the evaluation steps. Proxy memory on the window stats path is about 100 bytes per stats row, so the default bounds one evaluation to roughly 100 MiB The template pipeline evaluator (a `line_format` or `label_format` that calls a function) reads its pages past this bound, one page in memory, as Loki reads on. |
| `-ordered-json-metric-max-bytes` | — | `1073741824` | Bound of one read, not the fix for slow queries: the most bytes one read of the proxy-side ordered JSON metric evaluator takes from a VictoriaLogs raw rows response, and the largest response it builds. `0` uses the 1 GiB default; there is no upper bound. When the evaluator answers on its own step grid (the raw rows a parse-risk probe or the nested value guard sends a `\| json` or `\| logfmt` metric to), a read past it, past the decoded-body limit or past `-manual-range-metric-row-limit` is dropped and its time span is read again in parts sized from VictoriaLogs' count of its rows (one stats call that returns one row; four parts when the count is not known; at most 1024), four reads at a time (split again while a part passes a bound); each row adds to its series as it is read, at most two samples per series and step, so the request answers like Loki and the proxy holds the series, not the rows. Only a single nanosecond whose rows pass it, a response built above it, or another raw-row read past it answers HTTP `500` (`ordered JSON metric response exceeds N bytes; narrow the query or increase -ordered-json-metric-max-bytes`) instead of partial results. The default admits about one million rows of 1 KiB, the `-manual-range-metric-row-limit` default; on the e2e generator (about 290k lines and 300 MiB of rows per hour) that is roughly 3.5 hours in one read. Rows are streamed, not buffered, so raising it costs VictoriaLogs scan work and network transfer; lowering it makes the time chunks smaller and more numerous. Helm: `extraArgs.ordered-json-metric-max-bytes`. The evaluator answers only `\| json` range and instant metrics that need Loki's per-line semantics (surviving parser errors, `_extracted` labels, `keep`, a second parser, filters that accept the empty value without `drop __error__`). Summed `count_over_time`, `rate`, `bytes_over_time` and `bytes_rate` over a single `\| json` or `\| logfmt` parser, grouped by parsed labels (including `detected_level` and labels with underscores such as `service_version`) or ungrouped, with string label filters (`=`, `!=`, `=~`, `!~`) after the parser, are computed from VictoriaLogs `stats_query_range` buckets over `unpack_json`/`unpack_logfmt` and `filter` pipes and do not read raw rows; this includes Grafana's logs volume queries for plain, `\| json` and `\| logfmt` selectors with query-builder filters, and Logs Drilldown field breakdowns. Parser errors must be dropped unless a filter rejects the empty value (`pipeline="logs/loki"`, `field!=""`), which no unparsed line passes. A label VictoriaLogs stores under another spelling (`service_version` as `service.version`) is read from the stored field where the line carries it, as Loki reads structured metadata before a parsed key. Before answering, cheap `\| limit 1` probes check the range for a line the two parsers would read differently: a key parsed before a syntax error, a repeated key, an array value, a key spelled differently from the label Loki sanitizes it to (`service-version`, `service.version`, a nested `{"service":{"version":...}}`), a logfmt tab, or, when errors are not dropped, a stored value of a filter label on a line whose body yields none. One such line keeps the previous route: this evaluator for `\| json`, the native stats route for plain and `\| logfmt`. `loki_vl_proxy_parser_metric_evaluations_total{evaluator,reason}` counts which evaluator answered and why. Grafana Logs Drilldown requests without a JSON parser keep their dedicated routes. |
| `-ordered-json-metric-max-samples` | — | `10000000` | Safety cap on the samples (the points of all series) one proxy-evaluated metric answer holds. `0` uses the 10,000,000 default. The effective cap is the lower of this value and a quarter of the runtime memory limit (`GOMEMLIMIT`) at about 96 bytes per sample, and is never below 1,000,000, so a small proxy is not asked to hold more than it can. Exceeding it rejects the query with Loki's response-too-large `500` instead of returning partial results; the request error log line names `limit_flag=-ordered-json-metric-max-samples` and `limit_value`. It was a compiled-in one million: a high-cardinality count over 12h to 24h (for example about 140k series of ten points) is 1.3 million samples, which Loki answers. Size `GOMEMLIMIT` for the largest answers you expect; `-ordered-json-metric-max-bytes` still bounds the response in bytes. |
| `-label-filter-refill-max-pages` | — | `8` | Loki-compatible profile: further VictoriaLogs pages of at most `limit` rows a log query reads when a Loki label filter on a log line key no earlier stage exposes dropped rows VictoriaLogs matched (`{app="x"} \| user="u1"` without a parser), so the page still holds `limit` lines. A response reads at most (1 + N) x `limit` rows. `0` reads no further page: such a page can return fewer lines than the limit. |
| `-backend-timeout` | — | `120s` | Timeout for non-streaming VL backend requests. The remaining request budget (this timeout or an earlier request deadline) is passed to VictoriaLogs as its `timeout` query argument, so VictoriaLogs stops executing a query the proxy has given up on; VictoriaLogs caps it at its own `-search.maxQueryDuration`. A client disconnect cancels the in-flight VictoriaLogs request |
| `-stats-memory-max-parts` | — | `0` | Maximum number of bucket ranges after a fixed pipe memory refusal via HTTP 502. Zero disables recovery. Set 2 to 16 to allow sequential reads at the original step. |
| `-backend-retry-attempts` | — | `2` | How many times a VictoriaLogs read that fails for a reason a retry can fix is sent again before the client gets an error: a connection refused, reset or closed without an answer, and a `429`, `502`, `503` or `504` answer (a full select queue, a node restarting, a proxy in front that lost its backend). A 502 reporting a fixed pipe memory limit is not retried. `0` sends every read once |
| `-backend-retry-max-wait` | — | `5s` | The longest one VictoriaLogs call waits, in total, between its tries. `0` disables retries |
| `-backend-retry-budget-ratio` | — | `0.1` | Retries a replica earns per VictoriaLogs call: a sustained failure is retried for at most this fraction of the calls, plus a burst of 20 for a quiet replica. `0` to `1` |
| `-backend-min-version` | — | `v1.49.0` | Minimum VictoriaLogs version considered fully supported at startup compatibility gate (`v1.49.0`, the latest `v1.4x` release; every `v1.5x` release is supported; the proxy refuses to start below it unless `-backend-allow-unsupported-version=true`) |
| `-backend-allow-unsupported-version` | — | `false` | Allow startup when detected backend version is lower than `-backend-min-version` (unsafe override; the version is unsupported and untested, and the proxy keeps no fallbacks for it) |
| `-backend-version-check-timeout` | — | `5s` | Timeout for startup backend version compatibility check (`/health`) and for each version or feature probe |
| `-backend-version-reprobe-interval` | — | `5m` | How often the proxy reads the VictoriaLogs release again (`/metrics`) and probes the feature gates, jittered by 10%, one round at a time per replica. A release that is not seen for six intervals leaves the lowest-release window (behind a load balancer each read reaches one random member). `0` disables the periodic round (a release that is still unknown is retried on traffic every 5 minutes); a non-zero value below `10s` is raised to `10s` |
| `-backend-feature-probes` | — | `true` | Probe VictoriaLogs for the features the gates depend on: a few tiny read-only queries over an empty one-second window at startup and every re-probe interval, sent with the proxy's own backend auth and never counted as client requests. A probe decides a gate when no release is readable (behind `vmauth` without a `/metrics` route) and cross-checks it when one is (a probe can only turn a gate off below what the release allows, and an absent answer holds for the window). `false` decides the gates from the release alone |
| `-backend-version-url` | — | — | A VictoriaLogs `/metrics` URL the release is read from instead of the backend's (see [Backend version behind vmauth](#backend-version-behind-vmauth)). `http` or `https`, no credentials in the URL; redirects are not followed |
| `-backend-version-basic-auth` | `BACKEND_VERSION_BASIC_AUTH` | — | `user:password` sent to `-backend-version-url` and nowhere else; also `-backend-version-basic-auth-file` (Helm `backendVersionAuth.existingSecret`) |
| `-backend-version` | — | — | The VictoriaLogs release behind the proxy, for example `v1.54.0`, when no endpoint reports it. Like `-backend-version-url` it enables only the gates a feature probe confirms |
| `-stream-response` | — | `false` | Stream via chunked transfer. The status line goes out with the first row, so a VictoriaLogs body that is broken before it (not JSON, cut off, a row above 8 MiB) is answered with Loki's `500`; one that breaks after it ends the response abnormally (the connection is aborted, no closing JSON, counted in `loki_vl_proxy_internal_operation_total{operation="stream_response",outcome="aborted"}`), never as a complete-looking partial result |
| `-response-compression` | — | `auto` | Response compression codec: `auto`, `gzip`, `none` |
| `-response-compression-min-bytes` | — | `1024` | Minimum response size before frontend compression starts; smaller responses stay identity |
| `-response-gzip` | — | `true` | Deprecated compatibility switch; `false` disables response compression when `-response-compression` is unset |
| `-derived-fields` | — | — | JSON derived fields for trace linking |
| `-forward-headers` | — | — | HTTP headers to forward to VL |
| `-forward-authorization` | — | `false` | Forward client `Authorization` header to VL backend (adds `Authorization` to forwarded headers list) |
| `-forward-cookies` | — | — | Cookie names to forward to VL |
| `-cache-key-secret` | `CACHE_KEY_SECRET` | — | Secret keying the digests of credentials (forwarded headers and cookies, `-backend-basic-auth`) in cache keys; also `-cache-key-secret-file` (Helm `cacheKeySecret.existingSecret`; by default the chart keeps a generated `<release>-cache-key`). Same value on every replica to share credential-scoped entries across replicas and restarts; empty derives the key from `-peer-auth-token`, else a random key per process. See [Cache key secret](security.md#cache-key-secret) |
| `-backend-basic-auth` | `BACKEND_BASIC_AUTH` | — | `user:password` for VL basic auth; also `-backend-basic-auth-file` (Helm `backendAuth.existingSecret`) |
| `-backend-compression` | — | `auto` | Upstream compression preference: `auto`, `gzip`, `zstd`, `none`. `auto` detects loopback backends (localhost/127.x/::1) and disables compression for co-located VL, otherwise advertises `zstd, gzip`. |
| `-backend-tls-skip-verify` | — | `false` | Skip TLS on VL connection |
| `-tail.allowed-origins` | — | — | Comma-separated WebSocket Origin allowlist for `/loki/api/v1/tail` |
| `-tail.mode` | — | `auto` | `auto`, `native`, or `synthetic` for `/tail` streaming mode |
| `-tail.backend-retry-window` | — | `30s` | How long a live tail stays open and retries while VictoriaLogs restarts or fails; `0` closes the tail on the first failed call |
| `-tail.settle-delay` | — | `5s` | How far behind now a live tail reads, so lines VictoriaLogs makes searchable out of order are delivered; `0` reads up to now and can lose lines |

`-tail.mode=auto` prefers native backend tailing and falls back to synthetic polling when native streaming is unavailable. `native` disables the fallback, and `synthetic` forces the polling bridge even when the backend can stream natively.

A tail first sends the entries since `start`, up to `limit`, then the live ones, as Loki does: the newest `limit` entries, oldest first, with `start` one hour ago and `limit` 100 when the request sets neither. The history is read in the one VictoriaLogs query a tail makes before the websocket upgrade, held to `max_entries_limit_per_query` (`-max-entries-limit-per-query`, per tenant with `-tenant-limits`) and to `-backend-max-buffered-response-bytes`. It is best effort, as Loki's lookback is: a read that takes more than two seconds sends no history. The native stream does not repeat an entry the history sent. As in Loki, the history entries carry `detected_level` in the stream labels (in the entry metadata with `categorize-labels`) where live entries do not, and a `start` further back than `max_query_length` (`-default-max-query-length` or the tenant limit) sends no history.

A live tail delivers every line pushed after it started, as Loki's does. VictoriaLogs makes an ingested row searchable only when its in-memory buffer flushes (about a second, longer behind a cluster's `vlinsert`), so rows of one stream can become searchable out of order, and its live tail skips every row of a stream older than the newest one it already sent. The native tail therefore reads rows at least `-tail.settle-delay` old (5 s by default, VictoriaLogs' own default tail `offset`): lines reach a native or `auto` tail about that long after they are written, where Loki shows them within a second. The polled (`synthetic`) tail reads the last `-tail.settle-delay` again on every poll and drops the lines it already sent, so it keeps its latency. Sizing: 1-2 s covers one single-node VictoriaLogs buffer flush, but not clients that batch their pushes or a cluster `vlinsert` hop, so lines can be lost below the default; raise it behind a `vlinsert` that buffers longer; `0` reads up to now and loses lines that become searchable out of order. See the [limits registry](reference/limits-registry.md).

A live tail rides out a short VictoriaLogs outage. While VictoriaLogs refuses or resets the connection, times out, answers 429 or 5xx, or a native stream ends or breaks, the websocket stays open (the proxy keeps pinging the client), and the proxy reopens the native stream, or polls again, after a jittered wait that doubles from 250 ms to 5 s, for at most `-tail.backend-retry-window`. The reopened stream reads from the last line sent and drops the lines it already sent, so no line is repeated and the lines written during the outage arrive; the polled tail keeps its cursor. When the window is spent the tail closes with `1011` and Loki's `Internal Server Error`. A failure no retry fixes closes it at once: a row that is not JSON, a line above 1 MiB, a 4xx answer other than 429. A client that disconnects releases the VictoriaLogs call and the retry at once. `loki_vl_proxy_internal_operation_total{operation="tail_backend_retry"}` counts the waits (`retried`), the outages that ended (`recovered`) and the closes (`exhausted`, `permanent`).

`/loki/api/v1/tail` accepts at most 4 KiB per client WebSocket message and closes the connection with code `1009` when a client sends more. Log frames sent to Grafana are not limited by this.

A `502` can also mean a VictoriaLogs pipe exceeded its fixed memory limit (through VictoriaLogs 1.54). The proxy checks up to 4 KiB of the response prefix for that refusal before retrying. For a response of unknown length it checks only what the first read returns. A match ends retries for that read and increments `loki_vl_proxy_internal_operation_total{operation="backend_retry",outcome="memory_limit"}`. When the error layer recognizes this fixed refusal on a `502`, it returns `502` with `Backend query exceeded its memory limit`, even with retries disabled. An empty or unrecognized `502` still allows a retry. The shared memory budget in VictoriaLogs 1.55 and later can recover when another query finishes, so those refusals also allow a retry.

With `-stats-memory-max-parts=2`, a fixed pipe memory refusal reported as HTTP 502 on a `stats_query_range` read permits one split. The default is 0 (off). The proxy splits independent VictoriaLogs buckets on their original grid, including the offset, and reads the two parts sequentially under heavy-query admission. Sliding windows still use the full lookback. An unrecognized grid or a single bucket keeps the refusal. Generic gateway failures and shared memory pressure do not trigger this recovery.

A limit of N permits at most 2N−2 extra reads per refused stats call, before transport retries. Only a part that receives another fixed refusal can split again. A failed part fails the read. The proxy never returns a partial matrix. Track attempts with `loki_vl_proxy_stats_memory_split_total`.

A VictoriaLogs read that fails before VictoriaLogs answered with data is sent again, so the client gets the answer Loki would give instead of an error Loki would not have produced. The failures retried are a connection refused, reset or closed without an answer, and a `429`, `502`, `503` or `504` answer. The wait before each retry doubles from 200 ms to 2 s with jitter and is at least the `Retry-After` the backend sent, when a proxy in front of VictoriaLogs sends one (VictoriaLogs itself sends none). Nothing is retried after a timeout, after the client cancelled, when the request deadline would pass during the wait, while the circuit breaker is not closed, for a `4xx` other than `429` (VictoriaLogs rejected the query, retrying cannot fix it), for a `500` (VictoriaLogs failed the query itself), once an answer body is being read, and never for the delete call. A retry also needs budget: each call earns `-backend-retry-budget-ratio` of a retry and each retry spends one, so with the default a sustained outage adds at most 10% to the calls a replica sends to VictoriaLogs, however many tries each call is allowed. After the last try the client gets the same Loki error as without retries; VictoriaLogs' own text stays in the proxy log (`VictoriaLogs call failed, retrying`). `loki_vl_proxy_internal_operation_total{operation="backend_retry"}` counts `retried`, `recovered`, `exhausted`, `budget_denied`, `breaker_open` and `memory_limit`. `{operation="backend_retry_reason"}` counts every repeated read by why it was repeated (`status_<code>`, `deadline`, `transport`). This is the one retry of VictoriaLogs reads: the window reads of a log `query_range` repeat a read only for a failure it does not repeat (a VictoriaLogs `500`) that is no deadline, and read a batch again with fewer windows at once after a deadline, `429` or `503`; a lost backend (`502`, no answer) is not read again on top of the retry. The live tail has its own reconnect (`-tail.backend-retry-window`), and the cache calls between peers are not retried (a failed peer is a miss that VictoriaLogs answers).

Compression notes:

- `-response-compression=auto` keeps the optimized gzip path enabled for clients that advertise `gzip`.
- `-response-compression-min-bytes=1024` keeps small control-plane responses uncompressed and the proxy applies higher effective thresholds on metadata-heavy routes.
- peer-cache `/_cache/get` fetches follow the same preference order: `zstd`, then `gzip`, then identity.
- `-backend-compression=auto` auto-detects the backend address at startup: when the host is a loopback address (`localhost`, `127.x.x.x`, `::1`) it sends `Accept-Encoding: identity`, eliminating 25–35% decompression CPU with no bandwidth cost (loopback has no network overhead); when the host is remote it advertises `zstd, gzip` and the proxy safely decodes either on the way back. Use `none` to force identity for non-loopback local deployments (e.g. same host via a non-loopback IP).
- current VictoriaLogs docs describe HTTP response compression in general terms, not a guaranteed `zstd` select-query path, so in practice many deployments will still observe `gzip` or identity from stock VictoriaLogs today.
- Grafana `12.4.2` datasource proxy requests advertised `Accept-Encoding: deflate, gzip`, not `zstd`, in local verification, so the proxy keeps the frontend surface on `gzip`/identity only.
- The Helm chart now pins `-response-compression=gzip` and `-response-compression-min-bytes=1024` by default.

Backend version gate notes:

- On startup, proxy probes backend `/health` and inspects response headers for a VictoriaLogs semver.
- If detected version is below `-backend-min-version`, startup is blocked by default.
- Set `-backend-allow-unsupported-version=true` to bypass the gate at your own risk.
- If version cannot be detected from headers, proxy logs a warning and continues startup.
- Only a version that names VictoriaLogs counts: the `victoria-logs-<date>-<time>-tags-vX.Y.Z[-enterprise[-fips]]-<n>-g<hash>` build string reported by the VictoriaLogs `/metrics` endpoint (`vm_app_version`, `victorialogs_build_info`) or `VictoriaLogs/vX.Y.Z`-style headers. The version of `vmauth`, `vlagent`, `vmagent` or VictoriaMetrics that answers in front of VictoriaLogs, and a bare semver, are ignored.
- The release behind the proxy is not pinned at the first one seen: the lowest release observed in the last window decides every gate (a pool or a rolling upgrade never enables a feature one member lacks), the proxy reads it again every `-backend-version-reprobe-interval`, and an upgrade or a rollback changes the gates, the digest in cross-replica keys and the `capability set changed` log line without a restart. `GET /admin/capabilities` (admin-protected) shows the releases seen and every gate; see [capability gates](reference/capability-gates.md).
- An unknown version behaves as the `v1.49.0` floor: range metrics use `stats_query_range` buckets anchored with the `offset` argument, the metadata substring filter (`q` + `filter=substring`) is forwarded and `ip()` filters use `ipv4_range()`. Only the `v1.50`+ behaviour (dense pattern windowing, column-index `field_values`, `coalesce`) waits for the version. While the version remains unknown, for example when the startup probe ran before VictoriaLogs was ready or `/metrics` is not routed through a proxy in front of it, the proxy retries the `/metrics` version probe in the background at most once every 5 minutes, bounded by `-backend-version-check-timeout`. Make `/metrics` or a version response header reachable, or name another source (below).

### Backend version behind vmauth

`vmauth` answers `/metrics` and `/health` itself on its listen address (unless its `-httpInternalListenAddr` moves them elsewhere), so a route for `/metrics` in the vmauth configuration is never used: the proxy reads vmauth's own version, learns no VictoriaLogs release, and the gates that only a release decides (`vl.extra_filters_len`, `vl.math_quoted_constant_clone`, `vl.mixed_json_row_stats`) stay off. The proxy says so at startup in the `backend version compatibility check partial` (or `unavailable`) WARN line, whose `reason` names what answered (`metrics probe found no VictoriaLogs release (found vmauth-...)`), the HTTP status or the error, and in `loki_vl_proxy_backend_version_known 0`.

Choose one:

1. Set `-httpInternalListenAddr` on vmauth, so that its own `/metrics` moves to that address and the listen address forwards `/metrics` to VictoriaLogs according to the user's `url_map` (the same then holds for `/health`, so map both). No proxy flag is needed.
2. Point the proxy at a VictoriaLogs `/metrics` endpoint that is not behind vmauth (in a cluster, the `vlselect` service the queries go to):

   ```bash
   -backend=http://vmauth:8427
   -backend-version-url=http://vlselect:9471/metrics
   -backend-version-basic-auth=reader:password   # only when that endpoint needs it
   ```

3. Declare the release: `-backend-version=v1.54.0`. Use it only when no endpoint can be reached, and change it with every VictoriaLogs upgrade.

Only option 1 (a release VictoriaLogs reports through the address the proxy queries) turns on every gate of the release. Options 2 and 3 name a release the proxy cannot tie to that address, so they turn on only what the feature probes confirm: on `v1.54.0` that is `vl.math_quoted_constant_clone` and `vl.mixed_json_row_stats`, and not `vl.extra_filters_len`.

How a named release (`-backend-version-url` or `-backend-version`) is used; both flags need `-backend-feature-probes=true`, the default, and the proxy refuses to start otherwise:

| Case | Result |
|---|---|
| A probe finds present a feature of a gate's release or a later one, and the named release carries the gate | the gate is on, crash guards included |
| No probe confirms the gate | the gate stays as it is with no release known |
| A probe finds absent a feature the named release carries | the named release is not used (logged at WARN, marked `rejected` in `GET /admin/capabilities`) |
| The named release is older than a gate | the gate is off, and nothing is predicted from it |
| A release is also read from the backend (a response header) | the lowest release decides |

- The newest probed feature is from `v1.53.0`, so a named release never turns on `vl.extra_filters_len` (`v1.54.0`). With it off VictoriaLogs answers such a call itself, so answers do not change. On a `v1.49.0` or `v1.50.x` VictoriaLogs no probed feature proves the release, so a named one turns on no further gate there.
- The lowest release wins: among the releases the version URL answered in the window (a mixed cluster, or a URL that reaches different pods), between it and `-backend-version`, and against a release read from the backend.
- When the probes find a feature newer than the named release, the proxy logs a WARN asking to update it (`named_behind` in `GET /admin/capabilities`).
- `-backend-version` is reported as written (`backend_version_info`, `/loki/api/v1/drilldown-limits`) and satisfies strict mode: a release above every probe, such as one that does not exist, cannot be contradicted.
- `-backend-version-url` follows upgrades and rollbacks; `-backend-version` changes only with the configuration. Name the VictoriaLogs the proxy queries.
- The version URL is operator configuration. Its request carries none of the backend credentials, headers or tenant and nothing from a client request; it follows no redirect, reads at most 2 MiB and gives up after `-backend-version-check-timeout`. `-backend-tls-skip-verify` applies to it too. Logs never show its query string or credential.
- A failed read keeps what is already known. A periodic round logs `backend version read failed` at WARN when the reason changes. A contradicted or differing named release is logged at WARN once per change, and `GET /admin/capabilities` marks it `rejected`.
- `-backend-version-strict=true` accepts a release from either flag, and `-backend-min-version` applies to it.

## Built-In Protection Defaults

All protection controls are tunable via CLI flags:

| Flag | Env | Default | Description |
|---|---|---|---|
| `-max-concurrent` | — | `100` | Maximum concurrent requests admitted per replica; excess requests get `503` immediately (`Retry-After: 5`). The same value also bounds concurrent hot/cold/alerting backend operations, including fanout, until each response body is consumed or closed. `0` disables both |
| `-rate-limit-per-second` | — | `50` | Per-client request rate limit (requests/second) |
| `-rate-limit-burst` | — | `100` | Per-client burst allowance above the rate limit |
| `-cb-fail-threshold` | — | `5` | Number of backend failures within the sliding window required to open the circuit breaker |
| `-cb-open-duration` | — | `10s` | How long the circuit breaker stays open before entering half-open state |
| `-cb-window-duration` | — | `30s` | Sliding window duration for failure counting; sporadic failures outside the window do not accumulate |
| `-coalescer-disabled` | — | `false` | Disable request coalescing (singleflight); every concurrent request makes its own backend call — useful with `-cache-disabled` to measure raw translation overhead. It also turns off the request-level join (see [Identical requests and failed answers](#identical-requests-and-failed-answers)) |
| `-error-cache-enabled` | — | `true` | Hold failed read answers for their class's TTL so identical requests answer the held failure byte for byte instead of asking VictoriaLogs again |
| `-error-cache-transient-ttl` | — | `1s` | How long a backend failure (VictoriaLogs 5xx, 429 or queue timeout, a refused or reset connection) is held per request; timeouts are never held. `0` holds none |
| `-error-cache-data-ttl` | — | `5s` | How long a failure read from the window's data (series limit, line or response size limit, JSON parser or unwrap conversion error under a metric) is held per request. `0` holds none |
| `-error-cache-max-entries` | — | `4096` | Most failed answers held per replica, oldest evicted first |
| `-error-cache-max-bytes` | — | `8388608` | Most bytes of failed answers held per replica; one answer above 64 KiB is never held |
| `-error-cache-vl-refusal-ttl` | — | `5m` | How long a VictoriaLogs refusal of the query the proxy wrote (a parse error, a stats shape it does not run, a query over its `-search.maxQueryLen`) is held, for every window of the query, keyed by the VictoriaLogs release. At `30s` or more a refusal VictoriaLogs answered is pushed to every peer. `0` holds none |
| `-error-cache-peer-sync` | — | `true` | Push a VictoriaLogs refusal held `30s` or more to every peer (see [VictoriaLogs refusals](#victorialogs-refusals)) |
| `-vl-refusal-prediction` | — | `true` | Answer a call the detected VictoriaLogs release refuses before reading data without sending it (see [VictoriaLogs refusals](#victorialogs-refusals)) |
| `-backend-max-concurrent-heavy-queries` | — | `2` | Maximum concurrent heavy VictoriaLogs calls per replica (see [Heavy VictoriaLogs Query Admission](#heavy-victorialogs-query-admission)). `0` disables the limiter |
| `-backend-stats-split-max-parts` | — | `4` | Most parallel parts the native scan of the presence class over at least 1 h and fewer than 64 streams is read in, under one heavy-query slot, while VictoriaLogs' select slots are free (see [Split presence scans](#split-presence-scans)); also the time parts of a raw-row read over at least 1 h. `0` or `1` reads every scan and raw-row read as one call |
| `-backend-heavy-query-queue-wait` | — | `20s` | How long a heavy call waits for a slot before the request fails with `429` `too many outstanding requests`. `0` rejects immediately when all slots are busy |
| `-backend-heavy-query-min-range` | — | `6h` | Time range from which `stats_query_range`, `stats_query`, `hits` and unbounded raw `query` calls count as heavy, and metadata listings count as long-range scans. Must be `> 0` |
| `-backend-max-concurrent-metadata-scans` | — | `8` | Ceiling of the adaptive limit on concurrent long-range VictoriaLogs metadata listings per replica (`stream_field_names`, `stream_field_values`, `field_names`, `field_values`, `streams` spanning at least `-backend-heavy-query-min-range`), on their own limiter (see [Long-range metadata scans](#long-range-metadata-scans)). `0` disables the limiter |
| `-backend-min-concurrent-metadata-scans` | — | `1` | Floor of that adaptive limit: latency and failure feedback never shrink it below this. VictoriaLogs' select slots and memory still hold scans back when it has no room |
| `-backend-metadata-scan-memory-headroom` | — | `0.4` | Share of the memory available to VictoriaLogs (from its `/metrics`) that long-range scans must leave free. `0` disables the memory gate |
| `-backend-metadata-scan-latency-tolerance` | — | `1.5` | How many times its no-load duration a long-range scan that ran beside others may take before the adaptive limit shrinks. Must be `>= 1` |
| `-metadata-inventory-parallelism` | — | `4` | Hour and day bucket listings one label or field listing may have in flight while it is assembled from the time-bucketed inventory (see [Label inventory](#label-inventory)); its 5-minute and minute buckets and edges start the same number at a time and the rest at once after a read of the listing succeeded, within `-metadata-inventory-max-concurrent-reads`. `0` turns the inventory off: every listing is one VictoriaLogs call over the whole range |
| `-metadata-inventory-prefetch` | — | `true` | After a `/labels` listing, read in the background the label inventory buckets a moved window needs to be answered from memory (with `-metadata-max-staleness` above 0): the hours holding the window's start and end and the hour before its start and, when the listing came before an earlier listing's background read it needed had finished, the hour two before it, at most three and the window's own width of hours per listing (see [Label inventory](#label-inventory)). `false` keeps memory answers to the buckets requests read |
| `-metadata-inventory-max-concurrent-reads` | — | `32` | Most label inventory bucket scans in flight per replica across all requests and tenants, shared fairly by tenant. A request waits for a slot within its deadline and is never refused; background refreshes, prefetch, confirmations and warm-up take one only when one is free and are skipped otherwise. Row counts and the unaligned edges of near-now windows take no slot. `0` removes the bound |
| `-metadata-inventory-warm-horizon` | — | `24h` | Keep the label inventory's sealed hour and day buckets of the last H warm in the background for each tenant that recently listed labels with no forwarded identity, so the first `/labels` of a new window inside H reads only its live pieces from VictoriaLogs (see [Warm horizon](#warm-horizon)). `0` turns it off |
| `-metadata-inventory-warm-tenants` | — | `100` | Most tenants the warm horizon keeps per replica; the least recently seen leaves first, and one idle for the horizon leaves too |
| `-metadata-inventory-warm-label-values` | — | `8` | Label names per tenant, its most requested through unscoped `/label/{name}/values`, whose unscoped values buckets the warm horizon keeps warm too; `0` warms names only |
| `-metadata-inventory-warm-high-cardinality` | — | `2` | Stream label names per learned tenant, chosen by their distinct values (over 64) in one streams listing of the last sealed hour, whose values the warm keeps warm through the index store before any ask; needs the disk cache; `0` turns it off |

### Identical requests and failed answers

Identical read requests (same route, parameters, tenant, credentials and response profile) that arrive while one of them runs wait for it instead of running again, on GET and POST and with `-stream-response`:

- a success the response cache stored is read from there by every waiting request; a complete success the cache does not keep (a POST) is handed over in memory; a streamed or oversized success lets the waiting requests run on their own as soon as it flushes or outgrows what can be kept;
- a failure is handed over byte for byte (Loki's status, errorType and text) and held for its class's TTL, so the next identical requests answer it without running:
  - **transient**, `-error-cache-transient-ttl` (1s): VictoriaLogs 5xx, 429 or queue timeout, a refused or reset connection. Each replica asks VictoriaLogs about once per second per failing request, and the first request after VictoriaLogs recovers answers within that second. A failure that does not depend on the time window (a VictoriaLogs 5xx or 429, a refused or reset connection) is held for every window of the same query, so refreshes that move `end=now` answer it too; a 5xx specific to one window can fail the query's other windows for up to that second. For ten transient TTLs after such a failure (10 s by default) the query's requests of every window join one probe once the hold expires: the probe's failure answers them all, and the first answer from VictoriaLogs ends the probing for that query;
  - **data**, `-error-cache-data-ttl` (5s): failures read from the data in the request's window (Loki's series limit, a line or response size limit, a JSON parser or unwrap conversion error under a metric). A later window has its own key and answers at once;
  - **vl_refusal**, `-error-cache-vl-refusal-ttl` (5m): VictoriaLogs' refusal of the query the proxy wrote, given before any data is read and the same every time on the same release (see [VictoriaLogs refusals](#victorialogs-refusals)). A parse or stats shape refusal is held for every window of the query;
- never held or shared: the client's own cancellation or deadline (a waiting request whose client is still there starts again as the new leader), any timeout or body VictoriaLogs aborted (a retry may answer), a failure written after the first streamed byte, partial answers, the proxy's own `429` queue and load shedding, missing credentials, and failures the proxy cannot classify.

A windowed `query_range` (per-window log fetches) retries a failed window only while the circuit breaker is closed and the shared retry budget (`-backend-retry-budget-ratio`) allows, like every other VictoriaLogs read.

The class comes from the type of the error the request answered, and is kept only when the request's query plan can fail that way (a `vector(1)` reads no data, so it never holds a backend failure). Held answers stay in the replica's memory (only VictoriaLogs refusals reach peers, see below), bounded by `-error-cache-max-entries` and `-error-cache-max-bytes`, and are dropped on a configuration reload. Metrics: `loki_vl_proxy_error_cache_hits_total{class}`, `loki_vl_proxy_error_cache_stores_total{class}`, `loki_vl_proxy_error_coalesced_total{class}`, `loki_vl_proxy_request_coalesced_success_total`, `loki_vl_proxy_request_flight_saved_total`, `loki_vl_proxy_error_cache_entries` and `loki_vl_proxy_error_cache_bytes`. With `-debug-vl-calls-header` a held answer reports `X-Loki-VL-Cache-Result: hit`, a shared answer `X-Loki-VL-Cache-Result: shared`, and both `X-Loki-VL-Backend-Calls: 0`.

### VictoriaLogs refusals

Some queries VictoriaLogs refuses before it reads any data, and it refuses the same text the same way every time on the same release: a parse error, a stats shape `stats_query_range` does not run, a query (or, from v1.54.0, an `extra_filters` or `extra_stream_filters` arg) longer than its `-search.maxQueryLen`. The proxy writes every query itself after validating the request as Loki does, so such a refusal is a defect of the proxy's plan and the client reads Loki's `500 Internal Server Error`, or the answer of the fallback route the caller has for it.

- **Prediction** (`-vl-refusal-prediction`). Once the VictoriaLogs release is detected, a call it would refuse is answered with VictoriaLogs' refusal without being sent, from the query as the proxy is about to send it. The rules and the releases they hold for:
  - a pipe the release lacks (`coalesce` before v1.51.0);
  - `stats_query_range` shapes: a pipe ahead of the last `stats` pipe that cannot keep `_time` (`total_stats`, `sort`, `fields` without `_time`, a copy into `_time`; from v1.53.0 also `math`, `replace`, `unpack_*`, `unroll` and `extract` writing `_time`, which v1.49 to v1.52 run), and `limit` or `offset` after it;
  - `stats_query`: `limit` or `offset` after the last `stats` pipe before v1.51.0, and pipes that may never follow it;
  - a query longer than the `-search.maxQueryLen` a refusal of the same release named (learned, trusted for the refusal TTL);
  - a `math` pipe holding a quoted time constant in a call VictoriaLogs clones (the `limit` arg, live tailing) before v1.53.0. VictoriaLogs v1.49 to v1.52 would crash on it, so it is never sent; the client gets the answer a dropped connection gives.

  Before the release is known nothing is predicted (the call is sent and its answer classified), except the crash guard: a release that may lack the fix is guarded. Each rule is checked against VictoriaLogs' own query handlers (v1.49.0 and the newest release) by `TestVLRefusalPredictionMatchesVictoriaLogs`. Metric: `loki_vl_proxy_vl_refusals_predicted_total{rule}`.
- **Hold** (`-error-cache-vl-refusal-ttl`, 5m). A refusal, predicted or answered, is held for the request. A parse or stats shape refusal, which does not depend on the window, is also held for every window of its query. A refused `start`, `end`, `time`, `step` or `offset` arg and a length refusal are held for the exact request only, since the text can grow with the window. It is keyed by tenant, credentials, response profile, configuration epoch and VictoriaLogs release, so a reload or a new release asks again.
- **Peer sync** (`-error-cache-peer-sync`). A refusal VictoriaLogs answered and held for 30 s or more is pushed to every peer through the peer cache. A peer holds it only when it runs the same proxy build against the same VictoriaLogs release with the same routing configuration, and an answer computed with forwarded credentials stays on its replica. A peer holds it for the rest of the hold plus up to 15%, so one replica asks VictoriaLogs again first: the fleet sends about one call per refused query per hold. Predicted refusals are not pushed, since every peer predicts them without a call. Pushes are bounded (20 per second per replica). Metric: `loki_vl_proxy_error_cache_peer_sync_total{outcome}`.

Per-client rate limits identify clients by connection source IP and return `429` (`Retry-After: 1`). `-rate-limit-per-second=0` disables them; a burst of `0` with a positive rate rejects every request.

Shape per-client and global traffic at Grafana, ingress, or an outer proxy layer for additional control beyond these flags.

### Heavy VictoriaLogs Query Admission

VictoriaLogs lets each `stats`, `sort` or `uniq` pipe of a single query use up to 40% of its allowed memory (`-memory.allowedPercent`) and does not account for other queries running at the same time. A few long-range stats or raw-row calls running together can therefore exhaust VictoriaLogs memory, however each one is bounded. The proxy admits a bounded number of heavy VictoriaLogs calls per replica and queues the rest.

A VictoriaLogs call is heavy when it is:

- a raw `/select/logsql/query` fetch whose row bound (the `limit` argument or a trailing `| limit N` pipe) exceeds 10,000 rows, as proxy-side metric evaluation uses. Log queries, bounded by Loki's `max_entries_limit_per_query` sizes, are not heavy;
- an unbounded `/select/logsql/query` call spanning at least `-backend-heavy-query-min-range`;
- a `stats_query_range`, `stats_query` or `hits` call spanning at least `-backend-heavy-query-min-range`, with a bucket grid finer than 11,000 buckets (Loki's resolution limit), or without a resolvable time range at all (VictoriaLogs then scans every stream it stored).

Metadata lookups (`stream_field_names`, `stream_field_values`, `field_names`, `field_values`, `streams`) and tail requests are never heavy, so label browsing keeps working while heavy queries queue. Long-range metadata listings have a limiter of their own, `-backend-max-concurrent-metadata-scans`, described below.

At most `-backend-max-concurrent-heavy-queries` heavy calls run at once. A heavy call that finds every slot busy waits up to `-backend-heavy-query-queue-wait`, a budget shared by every heavy call of the same request; a released slot goes to the waiting tenant that holds the fewest slots. A rejection is proxy backpressure, not a backend failure: it never counts towards the circuit breaker, and Grafana-sourced requests receive the same 429 rather than an empty partial result. When the wait expires the request fails like Loki's query scheduler with a full queue: HTTP `429`, body `too many outstanding requests: heavy VictoriaLogs queries are limited to -backend-max-concurrent-heavy-queries=N per replica and this query waited -backend-heavy-query-queue-wait=D; ...`. The rejection is remembered for the request, so a fallback path does not queue a second time. A request whose client's own time (its deadline when it arrived, the tenant's `query_timeout`, a forwarding peer's budget) ends before its queue wait does not queue to be cancelled: with every slot busy it gets at once the answer the wait would have run into, Loki's timeout (HTTP `504`, `request timed out, decrease the duration of the request ...`), and the log line's upstream_error names the flags and how much time it had left. A deadline the proxy sets for part of the work keeps its wait. Waits and rejections are exported as the internal operation `backend_heavy_query_admission` with outcome `admitted`, `rejected`, `rejected_client_deadline` (that fail fast) or `canceled`.

Sizing:

| Deployment | `-backend-max-concurrent-heavy-queries` | Notes |
|---|---|---|
| Default, one VictoriaLogs node with 4-8 GiB | `2` | Two concurrent heavy stats states stay within 80% of VictoriaLogs allowed memory |
| Small (one VictoriaLogs with 1-2 GiB, a few Grafana users) | `1`, queue wait `25s` | Serializes heavy work; dashboards with many 24h panels load panel by panel |
| Large (VictoriaLogs with 32 GiB or more, or a cluster) | `4`-`8`, queue wait `20s` | Raise with VictoriaLogs memory; the fleet-wide total is replicas × this value |

The limit applies per proxy replica: with three replicas and the default, up to six heavy calls reach VictoriaLogs at once. Size VictoriaLogs memory for the fleet-wide total, or lower the value as replicas grow. Keep `-backend-heavy-query-queue-wait` below the Grafana data source timeout (30s by default) so queued panels fail with the documented `429` instead of a client timeout. The 20s default lets a Grafana Logs Drilldown service page over 7d, about 30 parallel heavy calls, finish with the default two slots.

#### Split presence scans

The native scan of an ungrouped `| json | logfmt` presence sum (the presence class) is one `stats_query_range` call. VictoriaLogs spreads one query over its cores by stream, so over a selector of one or two streams a long window is read on few cores. With `-backend-stats-split-max-parts` above 1 (default `4`) a scan of the class over at least 1 h and a selector of fewer than 64 streams is cut on its bucket grid into up to that many parts of at least 16 buckets, read side by side as the missing ranges of the stats extent cache: every bucket comes from exactly one part, the answer is assembled the way the cache assembles any partial answer, and the parts' buckets are stored for later windows under the same cache keys as one call's. The parts share one heavy-query slot and the one `-stats-query-range-concurrency` slot the scan holds: a heavy scan's own slot, or for a scan shorter than `-backend-heavy-query-min-range` a slot free at once (without one the scan stays one call), so they never raise the replica's heavy-call count.

A scan is split only when VictoriaLogs' read slots are free:

- the replica runs and queues no other heavy call, and reads no other scan in parts (two scans that start together: the second is one call);
- VictoriaLogs' `/metrics` (read by the metadata-scan limiter) shows its select gauges with no select for other clients, and two free select slots per part (the parts are lowered to fit);
- the selector's stream listing (capped at 64, remembered for 10 minutes, no metadata-scan slot) holds fewer than 64 streams;
- the adaptive query_range parallelism (fed by the parts' latencies) measures VictoriaLogs below `-query-range-latency-backoff` and its error threshold.

The class's listing of its selector's field names, read after the scan, takes no wait: over at least `-backend-heavy-query-min-range` it is admitted at once as a scan of its class (no admission jitter, no wait for a slot), so the limiter measures the class and the Drilldown field listings of the same range bucket that follow go without the wait of a class nobody has measured.

Otherwise the scan is one call: also when `/metrics` does not answer or lacks the select gauges (a vmauth in front of VictoriaLogs), or the metadata-scan limiter is off (`-backend-max-concurrent-metadata-scans=0`). Decisions are exported as the internal operation `presence_scan_split` (outcome `split`, `short`, `adaptive`, `busy`, `signal` or `streams`). Set `-backend-stats-split-max-parts=1` (Helm `extraArgs.backend-stats-split-max-parts: "1"`) to read every scan as one call.

Measured 2026-12-08 at the commit that made 4 the default, on VictoriaLogs v1.54.0 and v1.49.0 run as host processes (8 cores, 192,000 mixed JSON and logfmt rows per stream over 24 h, one-stream selectors, window = step = range / 240, 5 samples per cell), a cold query on a running replica (the window and step never asked before), the split against one call: 1 h 0.73-0.79x, 6 h 0.45-0.49x, 24 h 0.36-0.38x (24 h about 150 ms against about 410 ms), with the same answers. Over 200 streams four parts gained 1.2x and over 400 streams none, which is why many-stream selectors stay in one call.

#### Split raw-row reads

The raw-row evaluator of a `| json` or `| logfmt` metric (the shapes VictoriaLogs' stats cannot answer exactly, such as `sum by (worker) (count_over_time({app="api"} | json | logfmt | drop __error__, __error_details__ | worker!="" [1m]))`) reads its window in one `/select/logsql/query` call while the window fits its read bounds, and decodes the rows on one goroutine. Over a selector of few streams VictoriaLogs also reads that call on few cores. With `-backend-stats-split-max-parts` above 1, a read the evaluator answers on its evaluation grid over at least 1 h is read from the start in up to that many time parts of at least 15 minutes, side by side, under the read-slot checks of a split presence scan above: one split read per replica, no other heavy call, VictoriaLogs' select gauges with no select for other clients and two free select slots per part, fewer than 64 streams (a stream listing capped at 64, remembered for 10 minutes per selector), and the adaptive query_range parallelism below its backoff. A read that an exact label filter after the parser restricts to the rows it can let through stays one read (it holds few rows; parts made it no faster). The parts run under one heavy-query slot and merge in time order on the evaluation grid, so the answer is the one read's; a part past its read bounds is split again, as a read past them always was. Decisions are exported as the internal operation `raw_rows_split` (same outcomes as `presence_scan_split`). A cold read that splits sends the parts in place of the one call (four calls instead of one), plus a VictoriaLogs `/metrics` read (at most one a second per replica) and the stream listing once per selector and 10 minutes; a warm repeat sends no call, as before, and no cache key or cached byte differs.

Measured 2026-12-09 on VictoriaLogs v1.54.0 run as a host process (8 cores, 192,000 mixed JSON and logfmt rows per stream over 24 h, one-stream selectors, a fresh proxy per sample, window = step = range / 240), four parts against one read, with the same answers: `sum by (worker)` 1 h 12 against 27 ms, 6 h 31 against 102 ms, 24 h 99 against 380 ms; `sum by (pod_ref)` 1 h 12 against 23 ms, 6 h 43 against 109 ms, 24 h 134 against 397 ms.

### Long-range metadata scans

Loki answers `/labels` and `/label/{name}/values` from its index in milliseconds whatever the range. VictoriaLogs has no such index: a `stream_field_names`, `stream_field_values`, `field_names`, `field_values` or `streams` listing reads every row in its range (`stream_field_names` first lists every distinct stream), and VictoriaLogs admits any number of them (`-search.maxConcurrentRequests`) without accounting for their combined memory. What one scan costs depends on the data: on v1.52.0 with the e2e stack's 7-day retention, a 7-day `stream_field_names` scan held about 0.8 GiB and took 9 s one day and 35 s the next (the stack holds more than 100 000 distinct streams per 6 hours); seven at once from seven proxy replicas each ran past VictoriaLogs' 60 s limit and OOM-killed an 8 GiB VictoriaLogs, and eleven replicas warming their caches at a static two scans each did the same within a minute of starting. A large deployment can need many times that per scan; a small one a few megabytes. Two mechanisms keep this bounded without a constant sized to one data set.

#### Label inventory

Label names and values are listed from a time-bucketed inventory, so a request scans only what nobody has scanned yet. A listing over a range is the union of the listings of any partition of it, with hits summed (VictoriaLogs treats `end` as exclusive), so the proxy splits each window into UTC-aligned day, hour, 5-minute and minute buckets (at each point the largest aligned bucket that fits), keeps each sealed bucket in the read cache (memory, disk and the owner peer, so replicas share it), merges a missing hour or day from its cached children, and asks VictoriaLogs only for the unaligned edges, the last minute (never cached) and missing buckets, `-metadata-inventory-parallelism` (4) at a time per request. The merged listing is ordered as VictoriaLogs orders its own (hits descending, then natural order), so the answer is exactly that of one full-range call. A Grafana refresh that moves a 7-day window by seconds reads its two edges of under a minute each, plus, when an edge crosses a 5-minute, hour or day boundary, the minute and 5-minute buckets that newly fit there.

`/labels` reads only the set of names (it answers them sorted), so its listing may answer the pieces of a window finer than an hour (the unaligned edges, minute and 5-minute buckets) from the hour that holds them: the names of a piece are a subset of the names of that hour, so an hour whose names all appear in the rest of the window adds none, and when one would add a name the pieces are read as before. This applies once the window's own hour and day buckets are cached (a first load plans its pieces as before), only to an hour that ended more than an hour ago (rows that shippers deliver late land in the newest hours, whose ends stay read live) and, within `-max-metadata-cache-freshness`, only to a countable query whose hour carries its row count, so the row count every request takes over the window's settled hours confirms that hour too and a row written into a covered end makes the hour be read again on the next request. It is used when it saves calls and reads at most about twice what the pieces read: the hour is cached and all its names are known, or the pieces span at least half the hour and would take more than one round of `-metadata-inventory-parallelism` calls (an hour not cached is one row count and one scan, cached for every later window). A 24h window moved back by an hour or more (the label browser over an earlier day, a dashboard opened later) then makes 3 to 12 VictoriaLogs calls instead of about 19, depending on where its ends sit in their hours, and a refresh across an hour boundary 3 instead of 19. When a covering hour holds a name the rest of the window lacks, its pieces are read from VictoriaLogs whatever their own schedule says. `/label/{name}/values` and the other listings keep every piece, with hits and order.

A row count that validates a cached bucket is cut only once it runs longer than the listing it replaces (owner decision 2026-12-09): it waits `-inventory-count-budget` (default `2s`, the floor) plus the time the scope's last VictoriaLogs listing took, the tenant's when the scope has none yet. With no listing time known, a count past the budget waits for a listing of the scope or tenant already running and compares with its time; with none running it is cut at the budget, the scope starts no other count until its next listing ends, and that listing decides: faster than the cut count marks the scope slow, slower lets the next count wait for its time. The times live in each replica's memory only. A backend where every call is slow (a count as slow as a listing) therefore keeps its counts. Past that the count is stopped (`loki_vl_proxy_internal_operation_total{operation="backend_call_abandoned"}`, not an upstream failure) and the bucket is listed without it, and the scope (tenant, auth scope, query) starts no count for `-inventory-count-slow-for` (default `5m`). While no count confirms them, cached buckets inside `-max-metadata-cache-freshness` are listed again once their last read is `-inventory-count-slow-for` old: a stream backfilled into such a bucket appears within that time instead of on the next request. That is the only answer that can differ, and only while the scope's counts are slow; streams in uncached and edge pieces, and answers outside the freshness window, are unchanged.

With `-metadata-max-staleness` above 0 (default `10s`), `/labels` also answers a window from the inventory in memory, with no VictoriaLogs call, when every piece of its plan is there: its own bucket, or for a piece at an end of the window the smallest bucket of the same UTC day that holds it (a minute, 5-minute, hour or day bucket). That answer lists every name of one full-range listing and may list names the same UTC day holds outside the window, which is Loki's granularity: Loki lists the names of a day's index for any window that overlaps the day's data (measured on Loki 3.7.10: a window from 07:30 to 09:00 lists a label whose only row is at 06:40 the same day, and a window after the day's last row lists none). A holding bucket is used for a day only when the window's part of that day holds a non-empty bucket of its own, so a window without rows still gets no names. Inside `-max-metadata-cache-freshness` every bucket used must have been read, or confirmed by a row count, within `-metadata-max-staleness`; entries past that are confirmed in the background and the request reads VictoriaLogs as before. With `-metadata-inventory-prefetch` (default on), once a listing has its answer the buckets its moved windows need are read in the background inventory lane (one row count and one listing each, skipped when the metadata-scan limiter is closed), at most three and at most the window's own width of hours per listing, in this order: the hour holding the window's start, the hour before it, the hour holding its end (skipping hours cached or being read). A window of six hours or more reads up to three hours, an hour-long window one, a shorter window none. Each listing so reads the hour the next window moved back by an hour starts in, and the label browser moved back by minutes or by an hour is answered from memory. When a listing finds a bucket it needs still being read by an earlier listing (requests faster than the background reads), it also reads the hour two before its start, the hour the window after next starts in, one request earlier; listings asked slower read nothing more. A window that arrives while the background read of a bucket it needs is running waits for it, at most `-metadata-edge-refresh-budget`, instead of reading the bucket's pieces itself; an answer from the response cache starts the same background reads. Each replica answers from its own memory: a replica that holds the buckets only on disk or on a peer reads them once on its first listing. `-metadata-max-staleness=0` turns both off. The outcomes are exported as `loki_vl_proxy_internal_operation_total{operation="metadata_inventory",outcome="memory"}`, `{operation="metadata_inventory_memory_miss"}` (`uncached`, `unconfirmed`, `no_rows_evidence`) and `{operation="metadata_inventory_background"}` (`ok`, `skipped`, `error`).

A sealed bucket changes only when rows arrive with old timestamps. Each bucket is revalidated after a delay that grows with its age: the labels TTL (`-labels-cache-ttl`, 5 minutes) for buckets from the last hour, three times that up to 6 hours old, ten times up to a day, twenty times beyond, at most an hour; a bucket of a countable query whose row count is known (every empty bucket, and every hour and day bucket that ended more than an hour ago) that ended within `-max-metadata-cache-freshness` is confirmed on every listing, so rows backfilled into it are listed on the next request as in Loki, whether it held data or not (one row count covers each contiguous run of such buckets, shared by concurrent listings and reused for `-recent-tail-refresh-max-staleness`, so a repeat within it sends none; it is cheap for `*` and stream filters, but with a field filter it reads the filtered column of every row in the run's range, so it is not free there; a run that counts more rows than its buckets held and spans two UTC hours or more is counted once more by hour, `| stats by (_time:1h) count() as rows`, which finds the hour and day buckets that received rows in one call, while the 5-minute and minute buckets of a changed hour, a run inside one hour, and a run whose count by hour fails are halved to find them; the buckets found are rescanned at once, their scans reuse those counts, and `loki_vl_proxy_internal_operation_total{operation="metadata_inventory_run_hours"}` counts the counts by hour, outcome `ok`, `refused` (VictoriaLogs answered an error status or the breaker was open), `unexpected` (an answer that is not the hours of the run), `cancelled` or `error`, and `loki_vl_proxy_internal_operation_duration_seconds` times them); a non-empty 5-minute or 1-minute bucket carries no row count and follows the age schedule, and an hour bucket with rows that ended within the last hour (where rows that shippers deliver a little late land) is revalidated every labels TTL instead of being rescanned on every listing; other empty buckets are revalidated after the negative TTL (30 s) within the last hour, and older ones follow the age schedule. Hour and day buckets of a query made only of stream and field filters (no pipes, no word or phrase filters, whose count would read every message) carry their row count, read before the scan: revalidating them is a count (0.03-0.2 s per day for `*` on the e2e stack, against 5-20 s for the scan), a changed count forces a rescan, and they are revalidated at least every three labels TTLs. Rows in VictoriaLogs are append-only and retention drops whole days, so an unchanged count means an unchanged listing.

A listing reads its hour and day buckets `-metadata-inventory-parallelism` (4) at a time. Its 5-minute and minute buckets and edges (a 1h window ending now has about fifteen) start four at a time too, and all the rest at once as soon as one VictoriaLogs read of the listing succeeded, within the replica's `-metadata-inventory-max-concurrent-reads` (32). When a listing read of the replica succeeded within the last minute and none failed since, they all start at once from the beginning. Behind a backend that takes seconds for every call, a listing costs about one call latency per round of reads, so a cold near-now window takes two rounds instead of four, and a refresh that reads its due 5-minute and minute buckets again (a quiet service's empty buckets after the 30 s negative TTL, any bucket after the labels TTL) takes one, with the same calls and the same answer. A failed listing read ends the healthy state at once: listings that start after it send at most four calls before a failure stops them, and listings that started in the minute before the outage may each have sent all of their pieces, within the replica's read slots.

A bucket that fails (a 429, a backend error) stops the listing from starting new buckets but lets the scans already running finish and stay cached, so the retry continues where it stopped. A listing with a `limit`, a query that is not row-local (`stats`, `uniq`, `sort`, `limit`, subqueries, `_time` filters, query options), a window under 10 minutes, and a listing whose bucket is larger than the cache keeps are one full-range call, as before. `-metadata-inventory-parallelism=0` turns the inventory off. Its work is exported as `loki_vl_proxy_internal_operation_total{operation="metadata_inventory"}` with outcome `cached`, `revalidated`, `partial` or `scanned`.

#### Warm horizon

A first `/labels` of a window that no replica has listed before reads every hour of it from VictoriaLogs: about 63 calls and 0.8 s over 24 hours at the e2e stack's density. With `-metadata-inventory-warm-horizon=H` (default `24h`; `0` turns it off) the keep-warm loop keeps the sealed hour and day buckets of the last H warm for each tenant that recently listed labels, so such a listing finds every hour cached and reads only what no warm can hold: the row count that confirms the last `-max-metadata-cache-freshness` (Loki reads that window live), the unaligned edges and the pieces of the open hour. A window that ended before the open hour is answered from memory like a moved one. Answers are those of the listing without the warm.

- **Who is warmed.** A tenant is recorded from a non-empty `/labels` or `/label/{name}/values` answer for one tenant to a request that forwarded no user identity; the warm then reads as a request carrying only that `X-Scope-OrgID`, so it fills the keys such a request reads and keeps no request, header or credential. At most `-metadata-inventory-warm-tenants` (100) per replica; a tenant not seen for H leaves. With `-forward-headers`, `-forward-cookies` or `-metrics-trust-proxy-headers` the requests that carry those have per-user keys and are not warmed.
- **What is warmed.** The unscoped label names listing and, with `-metadata-inventory-warm-label-values=N` (default `8`), the unscoped values listings of the tenant's N most requested names (`service_name` through its derived-field listing; never `detected_level`). A name is learned from unscoped `/label/{name}/values` answers only (a listing under a selector or with a browse window reads other keys and records only its tenant), one ask a minute at most, and its asks halve once per horizon; a tie keeps the name already warmed, so names asked once each never push each other out, and at most eight names per keep-warm interval get their first warm. The first ask of a name is answered cold; its later windows find their hours warm.
- **High-cardinality names before any ask.** With the index store on (a disk cache) and `-metadata-inventory-warm-high-cardinality=K` (default `2`; `0` turns it off), a tenant's warm also reads one VictoriaLogs streams listing of its last sealed hour (at most 1,000 streams; 0.01-0.02 s at the e2e stack's density), counts the distinct values of each stream field in it, and adds the K fields with the most values over 64 (never `service_name` or `detected_level`) to the tenant's warm set. Those are the names whose first listing reads every stream of the window from VictoriaLogs. An added name has no asks, so it only takes a warm-set place no asked name holds, and it shares the eight-first-warms budget; its segments go to the index store, so the replicas of a ring read each other's. The probe's answer is kept in the index store for half the horizon, so a ring probes a tenant once per half horizon. Metric: `loki_vl_proxy_internal_operation_total{operation="metadata_inventory_warm_cardinality"}` (`probed`, `cached`, `deferred`, `error`).
- **After a restart.** With the index store on, the learned tenant IDs and their last-seen times (no request or credential) are kept as one index store entry that every replica merges into on its keep-warm ticks. A starting replica reads it (its disk, then the peers) a few seconds after start and warms those tenants without waiting for their next listing (`operation="metadata_inventory_warm_tenants"`, outcomes `persisted` and `restored`).
- **Cost and priority.** One row count and one hour listing per hour on a tenant's first warm, then one new hour per hour and the revalidation counts of the bucket schedule. One bucket at a time, after this replica's own VictoriaLogs calls drained (at most 1.6 s), never while VictoriaLogs is short of memory or select slots, and through the metadata-scan limiter as background work (skipped, never queued). The buckets go to the shared read cache, so a replica reads a peer's warm instead of VictoriaLogs. A new tenant is warmed a few seconds after its first listing; then on every keep-warm tick (75% of `-labels-cache-ttl`). The loop stops at shutdown.

- **After a deferral.** If the first label names fill stops under pressure, another successful unfiltered `/labels` lookup by the same tenant can trigger one background recheck. One-off requests do not trigger this extra work. It requires evidence of free select slots and, when configured, memory headroom. It yields to foreground work and keeps the original tenant and label budgets. A fresh attempt can repeat a count. Both attempts appear in `metadata_inventory_warm` operation counters. Regular refreshes keep their schedule.

#### Adaptive admission

The long scans that remain — listings spanning at least `-backend-heavy-query-min-range` or without a time range that the inventory does not split, and the day bucket scans of long listings — go through a limiter of their own, separate from the heavy-query one so a 7-day label browser never waits behind 7-day charts. Each such scan holds a slot only while its own call runs. Each replica learns the limit from what it can see of the backend:

- **Fleet share.** VictoriaLogs exports the selects it runs for all its clients (`vl_concurrent_select_current`) on `/metrics`. The ones it runs for others (the count minus this replica's own select calls, including any that were in flight when the `/metrics` read went out and ended before it returned) count against this replica's limit, so replicas that never talk to each other hold VictoriaLogs near one replica's limit rather than replicas × limit: a long scan already spreads over every core, and more at once only slow each other down. A scan deciding for the first time counts everything running (a scan of a listing nobody has measured first waits a random fraction of a second, so replicas that receive it at the same moment see each other; a field_names listing its request bounds to one selector and the request's window, the presence class's and the one that proves a parsed value restriction, is admitted at once as a measured scan of its class instead); a scan that has waited counts only what kept running through its wait, since long work stays and short calls leave gaps. Below `-backend-min-concurrent-metadata-scans` a replica may still start a scan while others' long work uses less than a quarter of VictoriaLogs' select slots, so other clients' charts cannot keep label listings out for ever.
- **Latency.** Each scan class (endpoint, range bucket and tenant) tracks its no-load duration the way Vegas tracks the base round-trip time: a faster scan lowers it at once, slower ones raise it slowly, per row when the scan's rows are known (counted buckets). A wave of scans slower than `-backend-metadata-scan-latency-tolerance` (1.5) times it shrinks the limit by 20%; a scan that used the whole limit within the tolerance grows it by 1/limit. The limit starts at 2 and stays between `-backend-min-concurrent-metadata-scans` (1) and `-backend-max-concurrent-metadata-scans` (8).
- **Distress.** A transport failure, a timeout or a 5xx on a scan halves the limit, once for the scans that failed together, and so does a rise of VictoriaLogs' queue-timeout counter; a rise of its queueing counter counts as a slow wave. A scan whose client went away, or that VictoriaLogs refused with a 4xx, is neither distress nor a sample: nothing is learned from it. While VictoriaLogs runs all its select slots, or for up to 10 s after it stops answering `/metrics` having answered it before, nothing new is admitted; a `/metrics` that keeps failing leaves the latency and distress feedback.
- **Memory headroom.** A scan is admitted only while the memory VictoriaLogs has in use, plus what this replica's scans in flight reserved and have not shown yet, plus the selects VictoriaLogs runs for others counted at this scan's cost (another replica's scan that started a moment ago holds none of its memory yet), plus the scan's own cost stays below `1 - -backend-metadata-scan-memory-headroom` (60%) of `vm_available_memory_bytes`. Memory in use is the anonymous resident set (`process_resident_memory_anon_bytes`, else `process_resident_memory_bytes`) minus the Go heap VictoriaLogs has freed but not yet returned to the OS (`go_memstats_heap_idle_bytes - go_memstats_heap_released_bytes`), which the next scans reuse. The cost of each class is learned from the peak growth of memory in use while its scans ran; measured beside other work it is only an upper bound. A listing a tenant has not scanned over this range yet takes the cost of the same listing over another range (scaled up by the ratio of the ranges from a shorter one), else twice another tenant's; a listing nobody has measured runs alone, only while VictoriaLogs runs no other select, and at most one at a time per replica. The only scan on an idle VictoriaLogs may use the headroom up to the brake mark below; one whose cost is only an upper bound, or was measured more than an hour ago, runs alone to be measured again rather than being refused for good. `/metrics` (about 40 KB) is read at most every 100 ms while scans are admitted and every 500 ms while they run.
- **Busy backends.** Where some select always runs, no listing is ever measured alone. A synchronous request whose listing has no cost of its own measured alone therefore goes ahead after waiting 2-4 s (randomised, so replicas that met the listing together see each other), on a fresh `/metrics` reading, once memory in use has held steady for 5 s (a large scan that started a moment ago keeps it growing) and no select started during its wait, reserving more than half of the room left in the budget: such escapes go one at a time.
- **Brake.** Behind every estimate, when memory in use passes a third of the way into the headroom (73% of the available memory by default; the container also needs room for the page cache) a replica stops its youngest scan, one every 500 ms while the memory stays above the mark. Its request gets the 429 with `the scan was stopped to keep VictoriaLogs' memory inside the headroom`, the stop counts as distress, and what the scan had grown to becomes its class's cost, so the class is not started again for an hour unless it fits below the mark.

A backend whose `/metrics` has no `vl_concurrent_select_*` series (a vmauth in front of VictoriaLogs, an older release) turns the fleet and memory signals off by itself — that process's memory says nothing about VictoriaLogs — and leaves the latency and distress feedback.

A synchronous request (Explore's label browser, `/series`, a 7-day `/labels`, Logs Drilldown's `detected_fields` whose `field_names` listing covers its whole range) waits up to `-backend-heavy-query-queue-wait` for each long scan (a label inventory listing's day-bucket scans together at most twice that), re-reading `/metrics` every 250 ms, and then fails with HTTP `429`, `too many outstanding requests: long-range VictoriaLogs metadata scans are limited to at most -backend-max-concurrent-metadata-scans=8 per replica (adaptive limit 1, floor -backend-min-concurrent-metadata-scans=1, VictoriaLogs running 7 of 16 selects, VictoriaLogs memory 43% used with 0% reserved by this replica's scans against -backend-metadata-scan-memory-headroom=0.40) and this query waited -backend-heavy-query-queue-wait=20s`, so the message says which signal closed the door; the buckets it did scan stay cached, so a retry continues where it stopped. The startup warm-up covers only the presets below `-backend-heavy-query-min-range` (the 1h preset by default), and only while VictoriaLogs has memory and select slots to spare; the long presets are warmed by the jittered keep-warm loop, or by the first request that needs them. Background inventory work — the startup warm-up, the keep-warm loop and the stale-entry refreshes of labels, label values and detected fields — never waits and never takes the last slot while a request could use it: a refresh that finds the limiter closed is skipped and retried on its next schedule, the cached answer keeps serving, a preset window whose warm-up failed (other than by being skipped) backs off (one keep-warm interval, doubling to one hour), the warm-up runs as the `/labels` request of a client without a tenant header so the buckets it fills are the ones such requests read, and the keep-warm interval is jittered by up to a quarter so replicas started together drift apart. Identical concurrent listings and bucket fills within a replica share one backend call; a request that shared a fill with a request that went away fills it itself. Admissions, waits, client rejections (`rejected`), background skips (`skipped`) and scans stopped by the brake (`shed`) are exported as `loki_vl_proxy_internal_operation_total{operation="backend_metadata_scan_admission"}`. Drilldown's `detected_fields` keeps its own scan timeout: it answers an empty list when that expires before a slot is granted, as it did before for a slow scan.

Sizing: the defaults need no tuning for the data size, that is their point. Raise the ceiling only for a VictoriaLogs with many cores and memory to spare; lower it to cap how many long scans a replica starts. Raise the headroom (0.5) when VictoriaLogs serves other clients too or runs close to its limit; lower it (0.2) on a dedicated node with a large limit. The headroom also leaves VictoriaLogs' page cache its room: it reads its parts through it. Lower the tolerance (1.2) to keep label browsing snappy at the cost of concurrency; raise it (2-3) when scan durations are noisy for other reasons. Set the ceiling to `0` to disable the limiter, or the headroom to `0` to keep only the fleet, latency and distress feedback. Keep `-metadata-default-lookback` bounded (12h by default) so a `/labels` without a range does not become a full-retention scan.

## Fixed Execution Limits

These protective limits bound what one request may do. Rejections are errors, not empty results; see [Security hardening migration](security-hardening-migration.md#execution-and-storage-limits) for rollout notes. Every limit that an operator may need to move is a flag — the table below names them — and a rejection answers Loki's text for the limit's class while the `request error` log line of the rejected request names the flag that bounded it (`limit_flag`) and its setting (`limit_value`), so a rejection tells the operator what to raise.

| Area | Limit | When exceeded |
|---|---|---|
| `line_format` | 64 KiB output per line; 16 MiB per response; 1 MiB template input per line; bounded template execution work; for the template functions: `-template-function-max-bytes` (default 65536) for the value of one call and `-template-regexp-max-work` (default 1073741824) for the regular-expression work of one run, through the limit resolver | `400` |
| Binary metric expressions | nesting depth 64; 1,024 child evaluations per request; 256 MiB of captured operand bytes; 64 MiB per operand response and encoded result (a range function of an unwrapped label at the root of a parser, under the Loki-compatible profile, streams past it instead); 5,500,000 output samples (Loki's largest answer) | `400` for evaluation and operand limits; `500` for errors raised while joining operands (including implicit many-to-one matches) |
| Manual range-metric rows | `-manual-range-metric-row-limit` (default 1,000,000 raw or stats rows); 64 MiB raw backend response; 64 MiB per stats bucket read (a `count`, `min`, `max` or `avg` over a range function longer than its step whose read over the whole range passes it is read again in time chunks, each under it, and folded as it is read); stats rows of at most 64 KiB each | `400` (`bad_data`) naming `-manual-range-metric-row-limit` for the row limit; `500` for the 64 MiB response, a single step whose window's stats pass 64 MiB, and the 64 KiB stats row |
| Heavy VictoriaLogs calls | `-backend-max-concurrent-heavy-queries` (default 2) running, queued for `-backend-heavy-query-queue-wait` (default 20s) | `429` (`too many outstanding requests`) |
| Ordered JSON metric evaluator | `-ordered-json-metric-max-bytes` (default 1 GiB) on one raw rows read and on the built response; `-manual-range-metric-row-limit` rows of one read. On the evaluator's own step grid a read past a bound is read again in time chunks, so only a single nanosecond past it answers | `500` for the byte cap; `400` (`bad_data`) naming `-manual-range-metric-row-limit` for the row limit |
| Metric query series | `-max-stats-query-series` (default 1000; Loki's is 500) | `400` with Loki's `maximum number of series (N) reached for a single query` on every metric path, range and instant; Grafana Logs Drilldown gets a partial result (`-drilldown-series-limit-mode`: Loki's cut by default, or the busiest series) and the `... returning partial results` warning |
| Label values responses | `-label-values-max-response-bytes` (default 64 MiB) read from one VictoriaLogs response of `/loki/api/v1/label/{name}/values`; per tenant as `label_values_max_response_bytes` | `500` with Loki's `rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (N vs. LIMIT)` and the flag appended; nothing is cached or indexed |
| Series responses | `-series-max-response-bytes` (default 1 GiB) on the Loki JSON answer of `/loki/api/v1/series`, the union of every `match[]` selector, built while the VictoriaLogs streams listing is read | `500` with Loki's `rpc error: code = ResourceExhausted desc = trying to send message larger than max (N vs. LIMIT)`; the log line names the flag |
| Request coalescer | 256 MiB per shared response body, or a larger configured response cap such as `-label-values-max-response-bytes` | error instead of silent truncation |
| VictoriaLogs response aborted after its headers (GET reads: label names and values, series, detected fields, hits and other metadata calls) | VictoriaLogs ends a started response with a raw abort line when a query outlives its deadline | `504` with Loki's `request timed out, decrease the duration of the request or add more label matchers (prefer exact match over regex match) to reduce the amount of data processed` when the request deadline or the `timeout` sent to VictoriaLogs ran out (or VictoriaLogs reported its deadline), otherwise `500` with `Internal Server Error` (the log line's `upstream_error` says `VictoriaLogs aborted the response after D, before it was complete; ...`); the partial body is never decoded or cached |
| Hot/cold merge | 64 MiB buffered per hot or cold response | error |
| Multi-tenant reads | `-multi-tenant-max-fanout` (default 64) tenants per request; `-multi-tenant-max-merged-response-bytes` (default 32 MiB) merged response | `400` (fanout) / `500` (merged response), Loki's text for each class; the log line names the flag |
| `/tail` client messages | 4 KiB per client message | WebSocket close `1009` |

### Flags for these limits

Each takes `0` to mean "use the built-in default", so a configuration that sets them all to `0` behaves exactly like one that sets none of them.

| Flag | Default | What it bounds |
|---|---|---|
| `-max-entries-limit-per-query` | `0` (uses `10000`) | Loki's `max_entries_limit_per_query` (Loki's default is `5000`). A log query (range or instant) asking for more lines gets Loki's `400` `max entries limit per query exceeded, limit > max_entries_limit_per_query (L > N)`; metric queries carry no entry limit; a label values request above it is capped. Per tenant through `-tenant-limits` / `-tenant-default-limits`, where `0` is unlimited |
| `-max-entries-limit-per-query-cap` | `false` | Lower a log query `limit` above `max_entries_limit_per_query` to that value and answer, instead of Loki's `400` (the proxy's behaviour before per-tenant limits) |
| `-max-query-length-bytes` | `0` (uses `131072`) | LogQL query string length. The default is Loki's `syntax.maxInputSize`, so the proxy rejects only what Loki rejects; lower it to reject long queries earlier |
| `-max-query-ast-nodes` | `0` (derived from `-max-query-length-bytes`) | Nodes a parsed query may have: expressions, pipeline stages and stream selector matchers. Loki has no such limit below its input size limit; the derived default refuses nothing the length limit accepts, so set a lower value only to refuse complex queries (HTTP 400 `query too complex: too many nodes`) |
| `-max-query-nesting-depth` | `0` (derived from `-max-query-length-bytes`) | Nesting depth of a parsed query (parentheses add none). Loki has no such limit below its input size limit; the derived default refuses nothing the length limit accepts (HTTP 400 `query too complex: nesting too deep`) |
| `-max-query-plan-time` | `10s` | Budget for the proxy's own parse, validation and lowering time of one request, not admission waits, cache reads or VictoriaLogs calls; HTTP 400 `query planning took longer than the limit` above it; `0` turns it off |
| `-own-limit-status` | `0` (Loki's `400`) | HTTP status for a limit only the proxy has: `-manual-range-metric-row-limit`, the `-binary-metric-max-*` budgets, `-multi-tenant-max-fanout`, `-max-query-ast-nodes`, `-max-query-nesting-depth` and `-max-query-plan-time`. By default they answer as Loki answers a query over one of its limits, `400` with that class's text, although Loki, having no such limit, would answer the query. Such an answer always carries the header `X-Loki-VL-Own-Limit: true` (the log line, not the header, names the flag), so a gateway that keeps Loki behind the proxy and retries a server error there can set `500`, or act on the header with the status left as Loki's, and the query is answered by Loki instead of failing; the text and the log line are unchanged. Loki's own limits (series, query length, lookback, message size) keep Loki's status and carry no header. Any `4xx` or `5xx` is accepted |
| `-label-values-max-response-bytes` | `0` (uses `64 MiB`) | Bytes of the VictoriaLogs answer to a `/loki/api/v1/label/{name}/values` request: one response, or the size the merged listing would have as one response when the metadata inventory lists it from time buckets. Above it the request fails as Loki's querier does above `grpc_server_max_send_msg_size` (`500` `rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (N vs. LIMIT)`, with this flag named), and nothing is cached or indexed. The VictoriaLogs response is about 1.7x the Loki JSON (it carries a hit count per value): 1h of a high-churn `pod` label on the e2e stack is 2.4 MB (54,405 values), 24h about 53 MB. The default is 16x Loki's default message size, so a day of such a label still answers; lower it towards 4 MiB to fail where Loki's defaults would. Per tenant as `label_values_max_response_bytes` in `-tenant-limits` / `-tenant-default-limits` |
| `-series-max-response-bytes` | `0` (uses `1 GiB`) | Bytes of the Loki JSON answer to a `/loki/api/v1/series` request, the union of every `match[]` and `match` selector. The proxy reads the VictoriaLogs streams listing as it arrives and stops at the limit, so it holds at most the limit and one entry, never the whole VictoriaLogs body. Above it the request fails as Loki's querier does above `grpc_server_max_send_msg_size` on its ingester message (`500` `rpc error: code = ResourceExhausted desc = trying to send message larger than max (N vs. LIMIT)`, with this flag named in the log line), and nothing is cached |
| `-backend-max-buffered-response-bytes` | `0` (uses `64 MiB`) | Bytes read from one VictoriaLogs response the proxy buffers (stats, volume and binary-operand responses, the encoded metric result, the Drilldown field, stream and label-filter listings, and the cold backend's backward chunks). A gzip or zstd response may also decode to the larger of `-backend-max-decoded-response-bytes` (256 MiB by default) and this value. Exceeding it returns `500` with Loki's message-size text (the log line names the flag) rather than a truncated result. Proxy memory grows with this value times the concurrent requests that buffer a response |
| `-backend-max-decoded-response-bytes` | `0` (uses `256 MiB`) | Least decoded size of one gzip or zstd VictoriaLogs response, on every route that reads one (a raw rows read of a proxy-evaluated metric, a log query, a listing). The decoded limit is the larger of this value and `-backend-max-buffered-response-bytes`. A response above it fails with Loki's message-size text (`500`, the log line names the flag that sets the limit) rather than a truncated result. Proxy memory grows with this value times the concurrent requests that read a large response; a raw rows read is also bounded by `-ordered-json-metric-max-bytes` and `-manual-range-metric-row-limit` |
| `-query-range-steps-oversize-bytes` | `0` (uses `128 MiB`) | Answer bytes above `-backend-max-buffered-response-bytes` that the settled steps of `-query-range-extent-cache` hold at once on one replica: the copy of an answer being stored and a merged answer being written from stored steps. An answer is kept up to the buffered limit plus what the budget has room for; a wide extraction list over hours (75 to 130 MiB) then keeps its steps and its repeat and moved windows stop reading VictoriaLogs. Out of budget the answer is written as always and its steps are not kept. `1` keeps no answer above the buffered limit (the earlier behaviour). The bytes counted are not the memory used: on the e2e stack the default added about 0.5 to 0.75 GiB of peak proxy RSS over the same build with `1` (wide lists over 6h to 24h). On a small replica set `1`. |
| `-binary-metric-max-operand-bytes` | `0` (uses `256 MiB`) | Operand-response bytes one binary metric expression may capture |
| `-binary-metric-max-arrays` | `0` (uses `2000000`) | JSON arrays one binary metric expression may allocate while joining operands |
| `-binary-metric-max-evaluations` | `0` (uses `1024`) | Operand evaluations of the binary metric expressions of one request; HTTP 400 `limit reached while evaluating the query` above it (Loki has no such limit) |
| `-binary-metric-max-depth` | `0` (uses `64`) | Nesting depth of the binary metric expressions of one request; HTTP 400 `limit reached while evaluating the query` above it (Loki has no such limit) |
| `-binary-metric-max-operand-samples` | `0` (uses `1000000`) | Samples of one binary operand the join reads (a number applied to a range metric by an arithmetic operator, such as `max_over_time(...) * 2`, holds no operand: the range metric's answer streams through the number). An operand over it is read again keeping only the series the join matches; still over it, HTTP 400 `limit reached while evaluating the query` (Loki has no such limit). The same 400 answers an answer the proxy holds whole to read it again (a binary operand, a union's answer, the input of `label_replace` or of an aggregation the proxy evaluates) that passes `-backend-max-buffered-response-bytes` with more samples than this bound. Per tenant as `binary_metric_max_operand_samples` in `-tenant-limits` / `-tenant-default-limits` |
| `-binary-metric-max-output-samples` | `0` (uses `5500000`) | Samples of the answers the proxy evaluates for one request (binary expressions, range metrics over raw rows, read whole or in time chunks, and the bucket merge of a range function at the root of a parser); HTTP 400 `limit reached while evaluating the query` above it, checked before the answer's first byte on every route (Loki has no such limit). With the flag omitted or zero the default covers 500 series at 11,000 points. A top-level parser bucket matrix can exceed that default only when it streams directly to a single tenant under a write deadline, within the configured series and per-series point limits. A positive flag or tenant limit is always enforced, even if set to `5500000`. Buffered readers and raw row evaluation keep the sample cap. A sample is held as 16 bytes, and an answer past `-backend-max-buffered-response-bytes` streams (any answer the proxy evaluates at the top of a request, binary expressions included; one held whole to be read again is bounded by `-binary-metric-max-operand-samples`). Per tenant as `binary_metric_max_output_samples` |
| `-metric-eval-max-points` | `0` (uses `1000000`) | Evaluation points of one metric window the proxy evaluates itself; HTTP 400 `limit reached while evaluating the query` above it. The request validation (Loki's 11,000 points) rejects every client request above it first unless it is set below 11001. Per tenant as `metric_eval_max_points` |
| `-json-error-check-max-probes` | `0` (uses `16`) | Range aggregations of one metric query checked for JSON parser errors; later ones are not checked (internal safety bound; no client error) |
| `-json-error-check-max-probe-depth` | `0` (uses `64`) | Query depth the JSON parser error check walks (internal safety bound; no client error) |
| `-json-error-check-max-hits` | `0` (uses `256`) | Spans one request records for JSON parser error confirmation (internal safety bound; no client error) |
| `-json-error-check-max-lookups` | `0` (uses `8`) | VictoriaLogs lookups one request spends confirming JSON parser error marks; past it the marks stay unconfirmed (internal safety bound; no client error) |
| `-json-error-check-lookup-rows` | `0` (uses `8`) | Marked rows one JSON parser error lookup reads (internal safety bound; no client error) |
| `-json-error-check-census-rows` | `0` (uses `1000`) | Groups and rows one JSON parser error census reads (once a lookup reads no failing line the pipeline keeps); above it the marks stay unconfirmed and each route answers as before the census (no error of its own; a `fallback` limit hit) |
| `-json-error-check-memo-max-entries` | `0` (uses `4096`) | Marked query texts remembered per process (internal safety bound; no client error) |
| `-json-error-check-memo-max-bytes` | `0` (uses `16777216`) | Bytes of marked query texts remembered per process (internal safety bound; no client error) |
| `-json-error-check-memo-max-text-bytes` | `0` (uses `65536`) | Longest query text remembered; a longer one is marked on every read (internal safety bound; no client error) |
| `-max-zero-fill-buckets` | `0` (uses `32768`) | Buckets the proxy zero-fills in a metric response |
| `-detected-fields-max-scan-lines` | `0` (uses `2000`) | Log lines the `/detected_fields` and detected-field-values scan reads per request |
| `-numeric-filter-guard-max-query-bytes` | `0` (uses `8192`) | Bytes of a log query written with the exact form of a number or size label filter after a parser; a longer query is written without the marks and answers 200 where Loki fails a value it cannot convert |
| `-numeric-filter-probe-slices` | `0` (uses `64`) | A metric with such a filter probes the newest 1/N of its window for a value Loki fails to convert, beside its counting read |
| `-numeric-filter-probe-min-slice` | `0` (uses `15s`) | Shortest slice the probe reads |
| `-numeric-filter-probe-max-slice` | `0` (uses `1m`) | Longest slice the probe reads |
| `-numeric-filter-probe-min-window` | `0` (uses `4m`) | Shortest window the probe runs for |
| `-numeric-filter-probe-clean-ttl` | `0` (uses `1m`) | A probe that found nothing is not sent again for the same tenant and text for this long |
| `-numeric-filter-probe-memo-entries` | `0` (uses `4096`) | Clean probes remembered per replica |
| `-patterns-max-backend-rows` | `0` (uses `20000`) | Log lines `/patterns` reads from VictoriaLogs for one request |
| `-patterns-second-pass-max-rows` | `0` (uses `8000`) | Log lines the `/patterns` second pass reads when the first pass mined too few patterns |
| `-patterns-second-pass-max-windows` | `0` (uses `8`) | Windows the `/patterns` second pass re-reads |
| `-patterns-exact-max-lines` | `200000` (`0` turns it off) | Lines of a range the `/patterns` exact reading takes from VictoriaLogs; a range with more is answered from the counts |
| `-patterns-max-counts-rows` | `0` (uses `250000`) | Rows the `/patterns` counts queries read from VictoriaLogs before the request samples lines instead |
| `-detected-labels-max-streams` | `0` (uses `50000`) | Streams one Logs Drilldown `detected_labels` request lists from VictoriaLogs v1.50+ in one `/streams` read over the whole window. A query with as many streams or more, or whose listing is above `-backend-max-buffered-response-bytes`, is read per label instead (`stream_field_names`, then `field_values` per name): the same answer, one more VictoriaLogs round. A capped listing is never followed by an uncapped one. Proxy memory per request: about 44 MB at 30,000 streams, 55 MB at 50,000, 79 MB at 100,000 (six labels each). VictoriaLogs v1.49 lists without a stream count cap, bounded by the bytes only; a listing above the bytes that the per-label reads do not replace is read again as a stream (one stream at a time) and answers exactly |
| `-multi-tenant-max-fanout` | `0` (uses `64`) | Tenants one multi-tenant request may fan out to; more returns `400` (`limit reached while evaluating the query`; the log line names the flag) |
| `-multi-tenant-max-merged-response-bytes` | `0` (uses `32 MiB`) | Bytes of a merged multi-tenant response; more returns `500` with Loki's message-size text (the log line names the flag) |

## Observability and Admin Surfaces

> **BREAKING in v1.56.0** — admin/debug endpoints and `/metrics` no longer share the main proxy listener by default.
>
> - `-server.register-instrumentation` now defaults to **`false`** (was `true`). The main proxy listener stops serving `/metrics` unless instrumentation is explicitly re-enabled.
> - Admin and debug endpoints (`/admin/*`, `/debug/pprof/*`, `/debug/queries`) move to a dedicated loopback listener on `127.0.0.1:3101` (configurable via `--admin-listen`) unless `-server.admin-auth-token` is set, in which case they stay on the main listener for back-compat.
> - `/metrics` can be hosted on a dedicated port via `--metrics-listen=:9091`; the Helm chart sets this by default and points the ServiceMonitor at it.
>
> **Binary users who scrape `:3100/metrics` today** must, after upgrade, either:
> - set `-server.register-instrumentation=true` to keep `/metrics` on the main listener (legacy behavior), OR
> - set `-server.register-instrumentation=true -metrics-listen=:9091` for a dedicated metrics port (recommended).

| Flag | Env | Default | Description |
|---|---|---|---|
| `-server.register-instrumentation` | — | `false` | Register `/metrics` and related instrumentation handlers. **BREAKING in v1.56.0** — default changed from `true` to `false` so the main listener no longer exposes `/metrics` unless opted in. Pair with `--metrics-listen` to host `/metrics` on a dedicated port. |
| `--admin-listen` | — | `127.0.0.1:3101` | Address of the dedicated admin/debug listener used when `-server.admin-auth-token` is empty. Bound to loopback by default so admin surfaces (`/admin/*`, `/debug/pprof/*`, `/debug/queries`) are unreachable from off-host. Set `-server.admin-auth-token` to keep these surfaces on the main listener instead. |
| `--metrics-listen` | — | — | Address of the dedicated `/metrics` listener (e.g. `:9091`). When set together with `-server.register-instrumentation=true`, `/metrics` moves off the main proxy listener so scrape traffic never competes with queries. Empty disables the dedicated listener. |
| `-server.enable-pprof` | — | `false` | Expose `/debug/pprof/*` |
| `-server.query-analytics-mode` | — | `off` | [Query analytics](observability.md#which-queries-reuse-cache) supports off, basic (624 series per replica) and detailed (also retain query text and expose the protected history). |
| `-server.enable-query-analytics` | — | `false` | Legacy alias for detailed when true and off when false. Enable [query history and six counters](observability.md#which-queries-reuse-cache) (624 series per replica). Protect `/debug/queries` because it includes query text. |
| `-server.admin-auth-token` | `ADMIN_AUTH_TOKEN` | — | Also `-server.admin-auth-token-file`. Token required on admin/debug endpoints (`X-Admin-Token` header or `Authorization: Bearer <token>`). When set, admin/debug routes are served on the main listener instead of `--admin-listen`; without it, enabling admin/debug routes on a non-loopback admin address fails startup |
| `-server.auth-users-file` | — | — | Caller authentication, off when empty. Path of a YAML users file (`users:` entries with `name`, `password_hash` (bcrypt) and/or `token_sha256` (hex SHA-256 of a bearer token), optional `tenant`). Set, every route on every listener except `/ready`, `/health`, `/healthz`, `/alive`, `/livez`, `/metrics` and the `/_cache/*` peer routes needs `Authorization: Basic` or `Bearer`; a missing or wrong credential gets `401 unauthorized` with `WWW-Authenticate` (a deliberate difference from Loki, which has no caller authentication). A missing, empty or invalid file stops the start. With it on, the admin and delete tokens are read from `X-Admin-Token` / `X-Delete-Token` only. Helm: `clientAuth.existingSecret`. See [Caller authentication](tenancy-and-auth.md#caller-authentication) |
| `-server.auth-users-reload-interval` | — | `30s` | How often the users file is re-read. A changed file that parses replaces the users; one that does not keeps the last good users, is logged and counts `loki_vl_proxy_auth_users_reload_failures_total`. `0` reads it at start only |
| `-server.auth-cache-ttl` | — | `5m` | How long a verified Basic credential skips bcrypt (cache keyed by HMAC-SHA256 with a per-process random key; no password kept); a refused one is refused without bcrypt for at most a minute. `0` runs bcrypt on every request |
| `-server.auth-max-concurrent-verifications` | — | `4` | Most bcrypt verifications in flight at once; cached credentials never wait. A request that waits a second for a slot gets `429 too many outstanding requests`. See the [limits registry](reference/limits-registry.md) |
| `-server.metrics-max-concurrency` | — | `1` | Maximum concurrent `/metrics` scrapes served at once (`0` disables the cap) |
| `-metrics.max-tenants` | — | `256` | Max unique tenant labels retained in `/metrics` before using `__overflow__` |
| `-metrics.max-clients` | — | `256` | Max unique client labels retained in `/metrics` before using `__overflow__` |
| `-metrics.duration-buckets` | — | — | Bounds, in seconds, of the duration histograms: comma-separated finite numbers above zero, ascending, at most 32; empty = `0.001,0.005,0.01,0.025,0.05,0.1,0.25,0.5,1,2.5,5,10,15,20,30,45,60,90,120`. Startup fails on any other value. Helm: `observability.metrics.durationBuckets`. See [Histogram buckets](observability.md#histogram-buckets) |
| `-metrics.export-sensitive-labels` | — | `false` | Export per-tenant and per-client identity metrics on `/metrics` and OTLP |
| `-metrics.trust-proxy-headers` | — | `false` | Trust user/proxy headers (`X-Grafana-User`, `X-Forwarded-User`, `X-Webauth-User`, `X-Auth-Request-User`, `X-Forwarded-*`) for client metrics/log attribution and backend context forwarding |
| `-log-user-header` | — | — | Header naming the end user who ran a query (`X-Grafana-User` with Grafana's `[dataproxy] send_user_header = true`): `enduser.id` on the `request`, `upstream_request`, `slow_request` and `slow_upstream_request` lines and the user in `/debug/queries`. Logs and the admin view only: never a metric label, never sent to VictoriaLogs, never part of a cache key. Client-sent and spoofable: restrict it with `-log-user-header-trusted-cidrs`. See [Who is loading the proxy or VictoriaLogs](observability.md#who-is-loading-the-proxy-or-victorialogs). |
| `-log-user-header-trusted-cidrs` | — | — | Comma-separated CIDRs or addresses of the TCP peers (Grafana, or the load balancer in front of the proxy) allowed to name the user through `-log-user-header`; a request from any other peer is logged under its tenant. Matches the connection's address, never `X-Forwarded-For`. Empty trusts every peer. An invalid value fails startup. |
| `-debug-log-raw-queries` | — | `false` | Include raw LogQL/LogsQL strings and backend query params in `debug`-level logs. By default each query is logged as `sha256:<8hex>+len=<n>` to keep PII out of operator log pipelines. Set to `true` only for ad-hoc investigation; INFO-level access logs are unaffected. |
| `-debug-vl-calls-header` | — | `false` | Add `X-Loki-VL-Backend-Calls` and `X-Loki-VL-Cache-Result` to every read response: the VictoriaLogs calls the request started before its response headers were written (a lower bound for a streamed answer; background work and other requests are not counted) and the response cache result (`hit`, `miss`, `shared` when an identical request in flight answered it, or `bypass` when none was consulted). For cache reuse checks, where process-wide metrics also count other clients. Loki sends neither header, so leave it off for clients. |
| `-slow-query-threshold` | — | `3s` | A client request taking at least this long is counted in `loki_vl_proxy_slow_requests_total{system="loki"}` and logged at `WARN` as `slow_request` with its LogQL and its steps (each VictoriaLogs call with its LogsQL, window, status, bytes and time; each proxy-side operation and route decision; each rewrite), whatever the request-log sampling. Live tail is exempt. Default: the 99th percentile of the weekly A/B benchmark's cold first loads. `0` turns it off. |
| `-slow-upstream-threshold` | — | `2s` | One VictoriaLogs call taking at least this long to the end of its body is counted in `loki_vl_proxy_slow_requests_total{system="vl"}` and logged at `WARN` as `slow_upstream_request` with its LogsQL, window, bytes and the client route it served. Default: rarer than 1 in 50 VictoriaLogs calls on the compose stack (98th percentile over 24h of heavy Drilldown use, timed to headers; above the 99.9th timed to the end of their bodies). `0` turns it off. |
| `-slow-query-log-raw-queries` | — | `true` | Slow lines carry the LogQL and LogsQL text, capped at 8 KB each; `false` carries their sha256 and length, as debug logs do without `-debug-log-raw-queries`. |
| `-slow-query-log-level` | — | `warn` | Level the slow lines are logged at: `warn`, `info` or `debug` (a line is written only when the logger's `-log-level` lets that level through), or `off`: no slow lines and no per-request trace, while `loki_vl_proxy_slow_requests_total` still counts slow requests. Use `off` or a lower level when slow lines are too many for your log pipeline. |
| `-log-body-format` | — | `event` | What the body of a client request, upstream call and error line says. `event`: the event name, as in earlier releases. `logfmt`: the event name followed by the operational keys as logfmt `key=value` pairs, for consumers that parse logfmt at query time. The pairs carry no query text, client address, user agent, user, tenant or credential, and the body is at most 1 KiB. The JSON keys of the line do not change in any mode. See [Logging](logging.md#log-body-format--log-body-format). |
| `-log-field-schema` | — | `legacy` | Keys of a log line. `legacy`: the keys of earlier releases, byte for byte. `both`: those keys and, beside them, the standard keys (`event.name`, `error.type` and `exception.message` on a failure, `trace_id` and `span_id` from an incoming W3C `traceparent` header), a per-request id (`loki_vl_proxy.request_id`) and `loki_vl_proxy.*` companions of the operational keys, with durations in milliseconds. `otel` (experimental): as `both`, and an old key that has a companion with the same information is left out. See [Logging](logging.md#field-schema--log-field-schema). |
| `-log-compact` | — | `false` | Write fewer log lines for the same facts. Off: every line, body, key and level is as in earlier releases. On: a slow request that succeeds writes one `slow_request` line that holds every field of its `request` line, not a `request` line too (a failed request keeps its `request` line); a background VictoriaLogs call that ends by cancel or timeout is logged at `WARN`, not `ERROR`, on its one `upstream_request` line, which carries the slow fields when the call is slow, with no `slow_upstream_request` line; the `upstream_request` line of a call VictoriaLogs answered below 400 is logged at `DEBUG` (`-log-level debug` writes it). See [Logging](logging.md). |
| `-translate-shadow-sample` | — | `0` | Share (0-1) of the queries the string translator translates (translation cache misses) that the typed query-plan lowering also translates, in the background, under the options the translator received, and compares with the translator's output. The outcome is counted in `loki_vl_proxy_lowering_shadow_total{result,construct}` (`match`, `mismatch`, `new_error`, `old_error`, `not_lowered`, `skipped`, `panic`, `budget`; a ranking, `stddev` or `stdvar` the proxy evaluates itself is compared as a whole query with what the proxy runs, `native_proxy_evaluated` when equal, `known_divergence` when the plan holds a level the proxy's route drops); a mismatch is logged at `WARN`, the queries redacted like debug logs, at most once per second. At most 2 comparisons run at once per replica (a sampled query that finds both busy is skipped) and each is dropped after 100 ms. Observe-only: the answer, the caches and the VictoriaLogs requests are never affected. `0` turns it off. |

## Peer Cache

For RF tradeoffs, resource budgets and backend protection, see
[Operating the fleet cache](fleet-cache-operations.md).

| Flag | Env | Default | Description |
|---|---|---|---|
| `-peer-self` | — | — | This instance address used for peer-cache ownership and fetches |
| `-peer-self-az` | — | — | This instance's availability zone (e.g. `us-east-1a`). When set, same-AZ peers are preferred when fetching keys at startup and warmup to reduce cross-AZ traffic. Falls back to any peer with fresh data when no same-AZ peer has the key. Helm chart can inject this automatically from the pod's topology label via the Kubernetes Downward API (see `peerCache.topologyLabel`). |
| `-peer-discovery` | — | — | Peer discovery mode: `dns`, `srv`, `http`, or `static` |
| `-peer-dns` | — | — | Headless service DNS name used when `-peer-discovery=dns` (e.g., `proxy-headless.ns.svc.cluster.local`) |
| `-peer-srv` | — | — | Full SRV record name used when `-peer-discovery=srv` (e.g., `_loki-vl-proxy._tcp.proxy-headless.ns.svc.cluster.local`). Port is read from the SRV record — no separate port flag needed. |
| `-peer-http-url` | — | — | URL returning a JSON peer list when `-peer-discovery=http`. Supported formats: simple array, `{"peers":[...]}`, Prometheus HTTP SD, Consul catalog. The URL is polled every `DiscoveryInterval`. |
| `-peer-static` | — | — | Comma-separated peer list used when `-peer-discovery=static` (e.g., `10.0.0.1:3100,10.0.0.2:3100`) |
| `-peer-timeout` | — | `2s` | Timeout applied to peer-cache owner fetches (`/_cache/get`) before falling back locally |
| `-peer-read-hedge-max-delay` | — | `200ms` | Longest a peer-cache read waits on one replica's response headers: past twice the measured header p99 (at least 5ms, at most this) it also asks the next replica, and with no replica left it reads VictoriaLogs after this maximum while the call finishes in the background, where `-peer-timeout` still suspends a paused peer. `0` turns hedging off |
| `-peer-auth-token` | `PEER_AUTH_TOKEN` | — | Also `-peer-auth-token-file`. Shared token used on `/_cache/get` and `/_cache/set` peer-cache requests. Strongly recommended for fleets so peer auth does not depend only on transient discovery/IP membership during startup. **Required by default in v1.56.0** — the proxy refuses to start when peer cache is configured (via `-peer-discovery` or `-peer-static`) and this token is empty, unless `-peer-insecure-ip-allowlist=true` is set. |
| `-peer-insecure-ip-allowlist` | — | `false` | Explicit opt-in for the legacy IP-allowlist-only peer auth (membership in the discovered peer set is the only check). When `true`, the proxy boots with `-peer-auth-token=""` and falls back to source-IP membership for `/_cache/get` and `/_cache/set`. **BREAKING in v1.56.0** — without this flag, a configured peer cache with an empty token now fails startup. |
| `-peer-replication-factor` | — | `2` | Replicas of every peer-cache key, owner included (1-5): the key's owner on the peer ring and the next distinct peers clockwise. Write-through writes are pushed to every replica (`/_cache/set`); a replica keeps a pushed copy in memory and on disk with the TTL it was sent with and never pushes it on. A lookup that misses memory and disk asks the replicas in ring order, owner first, skipping this instance and peers whose breaker is open, so a replica that lost its disk (including the owner itself), or whose owner is down, gets the key from the next replica instead of recomputing it. A peer serves from memory, then its disk. `1` keeps one copy on the owner. Entries computed with a user's forwarded credentials (`-forward-headers`, `-forward-cookies`) are never pushed. |
| `-peer-write-through` | — | `true` | Push eligible cache writes to the key's replicas (`/_cache/set`, `-peer-replication-factor`) to keep them warm under skewed traffic |
| `-fleet-flight` | — | `false` | Fleet single flight for cold `query` and `query_range` keys: a replica whose GET request misses every cache tier (memory, disk, peers) asks the key's owner in the peer ring (`/_cache/flight`, behind `-peer-auth-token`) to run or join the VictoriaLogs call, then stores the owner's answer in its own tiers and serves it as a cache hit. Identical requests that reach several replicas at the same moment (the HA copies of one alert rule evaluation) read VictoriaLogs once for the fleet. The replica makes its own call when the owner is down, slow to accept, busy, stops answering, computes another key, or has no answer to share; a failure is relayed only with the class the owner's error layer recorded (backend, data, VictoriaLogs refusal, request), never the owner's own cancellation, timeout or queue. Requests read with forwarded credentials stay on their replica. `false` makes every replica read its cold keys itself |
| `-fleet-flight-owner-timeout` | — | `200ms` | Longest a replica waits for a key's owner to accept a fleet flight request (connect and send its acceptance, before any VictoriaLogs work); after that it waits for the answer while the owner sends a heartbeat every second, and three missed heartbeats end the wait. `0` uses the default |
| `-fleet-flight-source-check` | — | `true` | A fleet flight request's source address must be a discovered or static peer, besides the peer token; turn it off only behind a proxy, mesh or load balancer that rewrites the source |
| `-fleet-flight-peer-rate` | — | `200` | Most fleet flight requests per second one peer source may send to an owner (burst twice that); beyond it the peer reads VictoriaLogs itself |
| `-fleet-flight-max-joiners` | — | `256` | Peers' fleet flight requests one replica serves at once as the owner of their keys; one beyond it is turned away at once and answered by that peer with its own call. `0` uses the default |
| `-peer-push-buffer-max-entries` | — | `8192` | Pushes kept per proxy, across all peers, while a peer cannot take them (breaker open or suspended, still starting, push queue full, or the push failed with a transport error, timeout, `429` or `5xx`), and replayed once the peer answers: one push first (the half-open probe), then rounds doubling up to 32, at most 8 in flight, with jittered backoff (250 ms to 10 s) after a failure. One entry per key, the newest value; each sent with the TTL it has left. Above the bound the oldest push of the largest backlog is dropped and counted. `0` turns buffering off (pushes a peer cannot take are dropped). See the [limits registry](reference/limits-registry.md) for sizing |
| `-peer-push-buffer-max-bytes` | — | `33554432` | Bytes of the values in the peer push buffer, across all peers (32 MiB). `0` turns buffering off |
| `-peer-bulk-serve-max-streams` | — | `2` | Peer restore streams (a replica with a new disk pulling its entries, `-cache-startup-peer-restore`) this replica serves at once; beyond them it answers 429 and the requester asks again. `0` serves none |
| `-peer-bulk-serve-max-bytes-per-second` | — | `67108864` | Ceiling of the bytes per second those streams send together (64 MiB/s). Below it they run at a lower priority than every query and peer read: they start at 2 MiB/s, grow while the replica shows no pressure and halve or pause when it does ([Restore from peers](disk-cache.md#restore-from-peers)). `0` sets no ceiling |
| `-peer-bulk-serve-max-pause` | — | `30s` | Longest a stream stays paused under severe pressure before it ends as throttled; the restoring replica keeps what it received |
| `-peer-write-through-min-ttl` | — | `30s` | Minimum TTL required to push a write-through copy to the owner peer. Also raises the TTL of empty label-list answers: max(`30s`, `-disk-cache-min-ttl`, this) |
| `-peer-hot-read-ahead-enabled` | — | `false` | Enable bounded periodic hot-read-ahead prefetch from peer hot indexes |
| `-peer-hot-read-ahead-interval` | — | `30s` | Base interval for hot-index pull cycles |
| `-peer-hot-read-ahead-jitter` | — | `5s` | Random jitter added to the read-ahead interval |
| `-peer-hot-read-ahead-top-n` | — | `256` | Number of hot keys requested per peer hot-index pull |
| `-peer-hot-read-ahead-max-keys-per-interval` | — | `64` | Max prefetched keys per read-ahead cycle |
| `-peer-hot-read-ahead-max-bytes-per-interval` | — | `8388608` | Max prefetched bytes per read-ahead cycle |
| `-peer-hot-read-ahead-max-concurrency` | — | `4` | Max concurrent hot-index and prefetch peer requests |
| `-peer-hot-read-ahead-min-ttl` | — | `30s` | Minimum remaining TTL required for a prefetch candidate |
| `-peer-hot-read-ahead-max-object-bytes` | — | `262144` | Max object size eligible for read-ahead prefetch |
| `-peer-hot-read-ahead-tenant-fair-share` | — | `50` | Per-tenant first-pass selection cap (% of key budget) |
| `-peer-hot-read-ahead-error-backoff` | — | `15s` | Base cooldown after read-ahead/index pull failures |
| `-warmup-max-jitter` | — | `0` (disabled) | Maximum random delay before label cache warmup starts on startup. Spreads fleet instances across a random window so they don't all hit VL simultaneously. Recommended: `5s` for ≤5 pods, `10s` for ≤15 pods, `20s` for ≤30 pods, `30s` for larger fleets. |

Peer-cache notes:

- the Helm chart manages `-peer-self`, `-peer-discovery`, and the mode-specific discovery flag automatically when `peerCache.enabled=true` (`peerCache.discovery` = `dns`, `srv` with `peerCache.srvName`, `http` with `peerCache.httpURL`, or `static` with `peerCache.peers`)
- AZ-aware peer selection (`-peer-self-az`) prefers same-AZ peers for key fetches; Helm auto-injects it from `metadata.labels['topology.kubernetes.io/zone']` via Downward API when `peerCache.topologyLabel` is set (default). Set `podLabels: {topology.kubernetes.io/zone: <zone>}` or rely on a platform webhook/node label syncer to populate the pod label.
- for `http` discovery with a Prometheus HTTP SD endpoint, per-peer AZ is read automatically from `labels.az` or `labels.availability_zone` in the SD response — no extra flag required
- `GET /_cache/peers` returns the current peer ring as `{"peers":[...],"self":"...","count":N}` — useful to verify discovery is working; like every `/_cache/*` endpoint it requires the `X-Peer-Token` header unless `-peer-insecure-ip-allowlist=true`
- `POST /admin/cache/flush` (admin listener, requires `-server.register-instrumentation=true`) purges this instance's caches; add `?peers=1` to also send `POST /_cache/purge` to every peer in the ring (each peer purges only itself)
- peer-cache fetches preserve owner TTL and can compress larger `/_cache/get` responses with `zstd` or `gzip`
- `loki_vl_proxy_peer_cache_error_reason_total{reason=...}` breaks opaque peer fetch failures into low-cardinality reasons like `timeout`, `transport`, `status_502`, `body_read`, and `decode`
- with `-peer-write-through=true` (default), writes with TTL above threshold are pushed to the key's replicas with their full TTL; a writer that is not a replica keeps only a memory shadow (at most 30s; at most 10% of L1 bytes and entry slots across all shadows), without an extra disk copy; shadow admission cannot evict owned/local entries
- values above the peers' accepted body size (8 MiB) are not pushed (`loki_vl_proxy_peer_cache_push_too_large_total`); entries a replica keeps in memory only stay off the fetching replica's disk too
- a replica that lost its disk refills on first lookup, one peer round trip per key; hits served by a replica other than the owner are counted in `loki_vl_proxy_peer_cache_backup_hits_total`
- a push a peer cannot take right now (its breaker is open after a timeout or failures, it is restarting, or the push queue is full) waits in the bounded push buffer (`-peer-push-buffer-max-entries`, `-peer-push-buffer-max-bytes`) and is replayed when the peer answers again, so the fleet returns to full replication on its own after a peer outage; reads never wait for it (a lookup skips a peer whose breaker is open). While a peer has buffered pushes, new pushes to it join them, so an older value never lands after a newer one. `loki_vl_proxy_peer_cache_push_buffered_total{reason}`, `..._push_replayed_total`, `..._push_buffer_dropped_total{reason}` and the `..._push_buffer_entries`/`_bytes` gauges show it
- set `-peer-auth-token` fleet-wide whenever peer cache is enabled; it avoids transient startup or discovery-flap `403` responses caused by IP-membership-only peer auth
- when `-peer-auth-token` is set, all peers must share the same token or peer-cache reuse will fail closed
- `/_cache/has?keys=k1,k2,...` is a batch key-presence endpoint (metadata only, no value data transferred) used internally during startup warmup; callers can also use it to pick the freshest peer for a given set of keys before calling `/_cache/get`
- startup warmup uses a two-phase peer-first strategy: one `/_cache/has` per peer to discover who has which label windows, then one `/_cache/get` per covered window from the freshest peer — only the first instance per window hits VL; see [Fleet Cache Architecture](fleet-cache.md#startup-coordination-and-fleet-restart-safety)

### Current Tuning For Higher Fleet Reuse

Use these knobs first:

- set `-warmup-max-jitter` for any fleet with ≥3 pods to prevent thundering herd on rolling restart (see sizing table in [Fleet Cache Architecture](fleet-cache.md#layer-1-startup-jitter))
- keep `-peer-write-through=true` (default) to warm owner shards under skewed traffic
- tune `-peer-write-through-min-ttl` so only stable/hot entries are replicated
- keep `-response-compression=gzip` for explicit Loki/Grafana-safe frontend behavior, or `auto` if you want the same gzip behavior through the legacy default
- keep `-response-compression-min-bytes` around `1-4KiB` to avoid wasting CPU on small metadata/control responses
- keep `-backend-compression=auto` for smart upstream negotiation: loopback backends get `identity` (no decompression overhead), remote backends get `zstd`/`gzip`
- keep `query-range-windowing` enabled with long history TTL and near-now freshness controls for mixed historical/live workloads

### Bounded Hot Read-Ahead

A bounded peer hot-read-ahead mode is implemented and can be enabled with:

```bash
-peer-hot-read-ahead-enabled=true
```

It keeps traffic bounded via key/byte/concurrency caps, jitter, tenant fairness, and error backoff.
See [Fleet Cache Architecture](fleet-cache.md#hot-read-ahead-bounded).

### Peer Cache Token Management

The chart auto-generates a Secret named `<release>-peer-auth` on first install when `peerCache.enabled=true` and neither `peerCache.authToken` nor `peerCache.existingSecret` is set. The Secret holds a single key `token` populated with a random value (`randAlphaNum 32`) and is reused on upgrade via Helm `lookup`. It is mounted into the container as a file and passed as `-peer-auth-token-file=/var/run/secrets/loki-vl-proxy/peer-auth/token` (see [Secrets in process arguments](security.md#secrets-in-process-arguments)). This satisfies the v1.56.0 "token required by default" startup gate without operator action.

To rotate or replace the token:

- **Rotate (chart-managed)** — delete the Secret and `helm upgrade` will regenerate it: `kubectl delete secret <release>-peer-auth && helm upgrade <release> charts/loki-vl-proxy`. All pods must restart to pick up the new value, so do this in a maintenance window or under a `RollingUpdate` strategy.
- **Externally manage** — set `peerCache.authToken` to a value (rendered into `<release>-peer-auth-literal`) or `peerCache.existingSecret` pointing at your own Secret (key `token` by default, override with `peerCache.existingSecretKey`). The chart will skip auto-generation. Pin the token this way for render-only GitOps flows or restricted RBAC, where `lookup` cannot read the existing Secret and would generate a new token on every render. Useful for GitOps flows that source secrets from Vault / External Secrets Operator.
- **Disable peer cache** — set `peerCache.enabled=false`; no Secret is created and the token gate is skipped because no peer cache is configured.

To restore the pre-v1.56.0 IP-allowlist-only behavior without a token, pass `-peer-insecure-ip-allowlist=true` via `extraArgs`. This is **not recommended**: peer auth then depends only on source-IP membership in the discovered peer set, which is brittle under discovery flap and pod IP churn.

The owner hot-index endpoint (`/_cache/hot`) is internal peer-cache surface area and should not be exposed publicly.

## Grafana Datasource Mapping

These Grafana Loki datasource settings now have a direct proxy-side mapping:

| Grafana Setting | Proxy Support |
|---|---|
| URL | `-listen`, optional `-tls-cert-file` / `-tls-key-file` |
| No Authentication | Supported by default |
| TLS Client Authentication | `-tls-client-ca-file`, `-tls-require-client-cert` |
| Skip TLS certificate validation | Grafana-side only |
| Add self-signed certificate | Grafana-side only |
| HTTP headers (`X-Scope-OrgID`, auth headers) | `-forward-headers`, `-tenant-map`, `-auth.enabled` |
| Forward `Authorization` specifically | `-forward-authorization=true` (or `-forward-headers=Authorization`) |
| Allowed cookies | `-forward-cookies` |
| Timeout | `-backend-timeout` for proxy→VL, Grafana datasource timeout for Grafana→proxy |
| Maximum lines | Grafana sends it as the query's `limit`; `-max-lines` applies only to a request without one |

Trusted user headers, `send_user_header`, what the request log records and what is forwarded to VictoriaLogs: see [Grafana user identity](tenancy-and-auth.md#5-grafana-user-identity). The recommended setup is `-log-user-header=X-Grafana-User` with `-log-user-header-trusted-cidrs`.

Alerting is not finished: the proxy supports legacy Loki YAML rules reads and Prometheus-style JSON rules/alerts reads against a configured backend (a read bridge to vmalert), but it does not evaluate rules or implement Loki's ruler API. Loki-compatible rule evaluation, rule writes and full ruler parity are planned work, not shipped.

## service_name stream filter

Loki assigns `service_name` at ingest; the proxy derives it on the read path from what VictoriaLogs stores: the
first non-empty of `service_name`, `service.name`, `service`, `app`, `application`, `app_name`, `name`,
`app_kubernetes_io_name`, `container`, `container_name`, `k8s.container.name`, `k8s_container_name`, `component`,
`workload`, `job`, `k8s.job.name`, `k8s_job_name`, else `unknown_service`. A `{service_name="x"}` selector is a
filter over those fields, which VictoriaLogs evaluates on every stream of the window: Logs Drilldown sends every
query of a service with that selector.

Two ways let VictoriaLogs pick a service's streams from its stream index instead. Both are off by default:

- `-service-name-stream-label-only` is a declaration. It needs no read beside each read and lowers VictoriaLogs'
  work, but it is exact only while the declaration holds. Prefer it where the declaration holds.
- `-service-name-stream-route` checks each read and is always exact, but adds a read and VictoriaLogs work. It is
  for a large, mostly idle VictoriaLogs where the declaration cannot be made.

### Automatic route: `-service-name-stream-route` (off by default, opt in)

The automatic route is **off by default**. Turn it on with `-service-name-stream-route=true` (Helm
`extraArgs.service-name-stream-route: "true"`); turn it off again by removing the flag or setting it to `false`.
Off, every query text, cache key and VictoriaLogs call is what the proxy sends without it.

**How it works.** For a log query of one service, each VictoriaLogs log read gets the stream filter
`{service_name="x" or service_name="", service.name="x" or service_name="", service.name=""}` in `extra_filters`.
That argument is ANDed with the query, so VictoriaLogs reads only the streams that can hold the service, through
its stream index. At the same time, over the same window and tenant, the proxy reads the rows that filter leaves out
and the derived filter keeps:

```
(service_name:="x" OR (service_name:="" "service.name":="x")) -{service_name="x" or service_name="", service.name="x" or service_name="", service.name=""} | limit 1
```

- The narrowed answer is used only when that read returns no row.
- A row, an error, a timeout or a narrowed read VictoriaLogs refuses (400, 422) sends the read again without the
  stream filter. That is the read the proxy makes with the route off, so every answer is the derived filter's.
- A found row (or a refused narrowing) is remembered per tenant and service for
  `-service-name-stream-route-violation-ttl` (default `1h`). It is kept in memory and pushed to every peer, so
  every replica then sends that service's log reads once, unnarrowed, with no read beside them. A violation of a
  request that forwards a user's credentials to VictoriaLogs stays on the replica that found it.
- No verdict that a window is clean is ever kept: each request proves its own reads. A row written later, also
  into an earlier window, is seen by the next request. A row that arrives while a request runs may be in or out
  of its answer, as for any VictoriaLogs read.
- A request makes at most two proof reads: its first window, then the rest of the request on that side.

**What is eligible.**
- `query_range` log queries (no metric function).
- The selector has a positive `service_name="x"` matcher with a value, and no matcher of a declared
  `-stream-fields` label.
- Only log reads (`/select/logsql/query`, and the `/select/logsql/hits` prefilter of a split read) at least
  `-service-name-stream-route-min-window` (default `30m`) long are narrowed.
- Everything else keeps the derived filter alone, with no read beside it:
  - metric queries and instant queries;
  - detected fields and labels, volume, patterns, label values and tail;
  - `!=`, `=~`, `!~` and empty matchers;
  - shorter reads;
  - reads the handler makes before the log read, such as the parser probe of `| json | logfmt`.

**What it costs.** Measured on 2026-11-26 on an isolated stack: VictoriaLogs v1.54.0, 598k rows, 28k streams, 15 services,
`service_name` a stream label on every row.

- **Bytes read.** The read beside the narrowed one processes every row the derived filter processes. Per read,
  narrowed plus proof read 1.20x to 1.46x the bytes of the derived filter alone, for example 6.2 MB instead of
  4.9 MB for a 1h read of the largest service.
- **Calls.** One more VictoriaLogs call per narrowed read: 2 instead of 1 for a plain log query, 3 instead of 2
  with `| json`. An exact repeat is answered from the cache with 0 calls either way.
- **Load.** With 8 concurrent clients for 60 s, mostly cache misses:

  | route | requests/s | p50 | p95 | VictoriaLogs CPU-s per request | VictoriaLogs calls per request |
  |---|---|---|---|---|---|
  | off | 231 / 216 | 26 / 28 ms | 78 / 86 ms | 0.028 / 0.029 | 1.33 |
  | on | 176 / 113 | 36 / 54 ms | 101 / 170 ms | 0.036 / 0.052 | 2.27 |

  That is 24% to 48% lower throughput, 30% to 98% higher latency, and 29% to 77% more VictoriaLogs CPU per
  request.
- **Single requests on that stack** were the same or slower cold: up to 3x on 30m windows.
- **In-process VictoriaLogs (v1.49.0 and v1.54.0, 11.5M rows, one service of 1200)**, with one read at a time,
  showed the case it is built for: log and `| json | logfmt` reads of 30m to 24h, 1.5x to 3.4x faster on a first
  read and 1.9x to 4.3x on repeats. Its sort and parser pipes run on the service's rows only. **That was not tested
  under concurrent load.**

**When to opt in.** All of these should hold:
- VictoriaLogs is large and mostly idle, so a read beside each read costs latency but not throughput.
- Log panels of one service read long windows with parser pipes.
- `-service-name-stream-label-only` cannot be used, because its declaration is false for some tenant or cannot be
  checked.

**When not to opt in.** Do not turn it on when VictoriaLogs is busy or CPU-bound, when most reads are short, or
when the declaration of `-service-name-stream-label-only` holds. In the last case prefer that flag: it narrows
log and metric reads alike with no extra read, so it lowers VictoriaLogs' work (reads 1.3x to 3.7x faster on a first read and 3.7x to 9.4x on repeats, measured),
while the route never does.

**Check it on your own deployment.**
1. Enable it on one replica, or in a staging stack, with `-debug-vl-calls-header`.
2. Compare the same Logs Drilldown and Explore views with it on and off:
   - `X-Loki-VL-Backend-Calls` per request;
   - the request duration histograms (`loki_vl_proxy_request_duration_seconds{endpoint="query_range"}`);
   - VictoriaLogs' own `process_cpu_seconds_total` and `vl_http_requests_total{path="/select/logsql/query"}`.
3. Watch what the route decides, by outcome, in `loki_vl_proxy_internal_operation_total{operation="service_name_stream_route"}`
   and its `_duration_seconds` histogram:

   | outcome | meaning |
   |---|---|
   | `narrowed` | the proof was clean and the narrowed answer was used |
   | `violation` | the proof found a row; the read went out again without the filter |
   | `proof_failed` | the proof erred or timed out; the read went out again |
   | `narrowed_read_failed` | the narrowed read failed; the read went out again |
   | `narrowed_read_refused` | VictoriaLogs refused the filter; remembered |
   | `proof_bound` | the request reached its proof bound; the read went out unnarrowed |
   | `remembered_violation` | a held violation sent the request to the derived filter alone |
   | `violation_sent_to_peers` / `peer_violation_received` / `peer_violation_rejected` | the peer push of a violation |

   The per-request log line carries these as `proxy.operations_by_type` at `DEBUG` (see [observability](observability.md)).
4. Keep it only if `narrowed` dominates, latency drops, and VictoriaLogs CPU per request does not rise beyond what
   you accept. Many `violation` or `remembered_violation` outcomes mean the deployment stores `service_name` or
   `service.name` as regular fields, and the route then only adds reads.

### Declared: `-service-name-stream-label-only` (off by default)

It writes the same stream filter into every
plan-served selector with a positive matcher, log and metric queries alike, with no read beside it, and replaces
the automatic route when set. It relies on a statement about how the deployment ingests; turn it on only when both
hold for every tenant:

- `service_name` is stored only as a stream label, or not at all: no structured metadata, OpenTelemetry log
  attribute or JSON key named `service_name` outside the stream fields (the Loki push route keeps the
  `service_name` label in the stream; OpenTelemetry ingestion stores `service.name`, not `service_name`);
- `service.name` is never a regular field of a row whose stream has a `service.name` label (an OpenTelemetry log
  attribute `service.name` beside the resource attribute). A `service.name` that is a regular field of streams
  without that label is fine.

Both can be checked in VictoriaLogs over a window (checked on v1.49.0 and v1.54.0); each query must return no
rows. The first finds a regular `service_name` field, the second a regular `service_name` beside a stream label of
another value, the third the same for `service.name` (a stream label value holding a `"` is reported too, which
errs on the safe side):

```
service_name:* -{service_name=~".+"} | limit 1
{service_name=~".+"} | extract_regexp `service_name="(?P<__sn_tag>[^"]*)"` from _stream | filter -service_name:eq_field(__sn_tag) | limit 1
{service.name=~".+"} | extract_regexp `service\.name="(?P<__sd_tag>[^"]*)"` from _stream | filter -"service.name":eq_field(__sd_tag) | limit 1
```

With the flag the selector keeps its derived filter, so the rows kept are those it keeps without the flag; only
the streams VictoriaLogs reads change. The stream filter is written for a positive matcher with a value; `!=`, `=~`, `!~`,
`service_name=""`, a selector that already has a stream filter from `-stream-fields`, the delete API and queries
the string translator serves keep the derived filter alone. Answers read with the flag are cached under keys of
their own, so turning it off never serves one. With `service.name` stored as a regular field only, the flag has
nothing to gain and costs VictoriaLogs about a millisecond more on the first read of a window.

