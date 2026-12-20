---
sidebar_label: Observability Guide
description: Metrics, dashboards, alert rules, and structured logging for loki-vl-proxy. Covers Prometheus, OTLP, and Grafana dashboard.
---

# Observability Guide

Loki-VL-proxy emits the same core operational signals in two forms:

| Signal | Transport | Format | Best use |
|---|---|---|---|
| Metrics | Pull | Prometheus text at `/metrics` | Prometheus, Grafana Agent, Alloy, VictoriaMetrics, kube scraping |
| Metrics | Push | OTLP HTTP JSON to `/v1/metrics` | OpenTelemetry Collector, vendor OTLP gateways |
| Logs | Stream | Structured JSON on stdout/stderr | Fluent Bit, Vector, OpenTelemetry Collector, Docker/Kubernetes log agents |

The intent is parity, not two separate products. Prometheus scrape and OTLP push carry the same proxy-centric metric families, units, and low-cardinality request dimensions for the important operational paths. Prometheus uses label keys such as `system`, `direction`, `endpoint`, `route`, and `status`; OTLP exports the same dimensions as semantically aligned attributes such as `loki.api.system`, `proxy.direction`, `loki.request.type`, `http.route`, and `http.response.status_code`.

That shared model is what makes the packaged dashboard portable across scrape-backed and OTLP-backed setups without rewriting the operator view:

- request volume and latency
- backend latency
- cache hit/miss behavior
- translation failures
- tenant and client hot spots
- client status and query-length outliers
- process/runtime and host-level health

The proxy also now keeps more expensive metadata paths deliberately warmer than live log queries:

- live query and tail paths stay on short TTLs so fresh log visibility is not stretched unnecessarily
- slower-changing metadata such as labels, field lists, field values, and patterns are cached more aggressively
- Drilldown prefers backend-native metadata discovery where it is safe, which reduces proxy-side rescans and lowers CPU pressure on repeated field/label browsing

## Observability Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /ready` | Readiness probe (checks backend `/health` and circuit-breaker state) |
| `GET /metrics` | Prometheus text exposition. Off by default in the binary (`-server.register-instrumentation=false`); when enabled it is served on `-listen`, or on `-metrics-listen` when set. The Helm chart enables it on a dedicated `:9091` listener. Bounded by `-server.metrics-max-concurrency` |
| `GET /admin/capabilities` | The VictoriaLogs releases the proxy has seen, the effective (lowest in the window) release, every capability gate with what decided it, probe mismatches and the gate set's epoch and digest (admin-protected like `/admin/cache/flush`; see [capability gates](reference/capability-gates.md)) |
| `GET /debug/queries` | Query analytics endpoint (disabled by default, `-server.enable-query-analytics`) |
| `GET /debug/pprof/` | Go pprof profiling endpoints (disabled by default, `-server.enable-pprof`) |

Admin and debug routes (`/admin/*`, `/debug/*`) are served on the loopback `-admin-listen` address (default `127.0.0.1:3101`) unless `-server.admin-auth-token` is set, in which case they move to the main listener and require the token.

## Logs

### JSON Log Shape

Default logs are emitted as JSON and already use OTel-friendly top-level keys:

```json
{
  "timestamp": "2026-04-05T18:03:27.214918Z",
  "severity": {
    "text": "INFO",
    "number": 9
  },
  "body": "request",
  "component": "proxy",
  "http.route": "/loki/api/v1/query_range",
  "url.path": "/loki/api/v1/query_range",
  "http.request.method": "GET",
  "http.response.status_code": 200,
  "loki.request.type": "query_range",
  "loki.api.system": "loki",
  "proxy.direction": "downstream",
  "event.duration": 42000000,
  "loki.tenant.id": "team-a",
  "loki.query": "{service_name=\"api\"} |= \"error\"",
  "client.address": "10.0.0.12:51884",
  "enduser.id": "grafana-user@example.com",
  "enduser.source": "grafana_user",
  "cache.result": "miss",
  "proxy.duration_ms": 42,
  "upstream.calls": 1,
  "upstream.calls_by_type": {
    "vl:select_logsql_query": 1
  },
  "upstream.status_code": 200,
  "upstream.duration_ms": 31,
  "upstream.duration_ms_by_type": {
    "vl:select_logsql_query": 31
  },
  "proxy.operations_by_type": {
    "translate_query:translated": 1
  },
  "proxy.operation_duration_ms_by_type": {
    "translate_query:translated": 4
  },
  "proxy.overhead_ms": 11,
  "flow.cache.lookups": 3,
  "flow.cache.misses": 3,
  "flow.vl.calls": 1,
  "flow.vl.ms": 33,
  "flow.proxy.ms": 9
}
```

The example is shortened; the Log line reference below lists every field.

That makes the log stream usable in two ways:

- plain JSON ingestion with no transformation
- low-friction mapping into the OpenTelemetry log data model

### Log line reference

[Logging](logging.md) lists every line the proxy writes, its level, its limits and flags, every key and how to
find a failed request. This section describes the lines about client traffic.

Every line is one JSON object. The proxy writes these lines about client
traffic (the rest of the log, such as `upstream_request` for each call to
VictoriaLogs or the cache and tail internals, is described under Log Sources):

| Line (`msg`) | Level | When |
|---|---|---|
| `request` | `INFO`; `WARN` for 4xx, `ERROR` for 5xx | once per client request, subject to Adaptive Log Sampling |
| `request_digest` | `INFO` | a periodic summary (`requests.total`, `requests.ok`, `requests.errors`, `requests.rate_per_sec`, `latency.avg_ms`, `latency.max_ms`, `cache.hit_pct` (the share of requests the answer cache served), `cache.shared_pct` (the share an identical request in flight served: no cache reuse), an error breakdown) replacing the OK `request` lines above `-log-rate-threshold` |
| `slow_request` | `WARN` | a client request at or over `-slow-query-threshold`, whatever the sampling. With `-log-compact` it is the one line of a slow request that succeeds and holds every field of the `request` line |
| `slow_upstream_request` | `WARN` | one VictoriaLogs call at or over `-slow-upstream-threshold`, whatever the sampling. With `-log-compact` a background call that ended by cancel or timeout writes its `upstream_request` line with these fields instead |
| `capability set changed` | `INFO` | once per change of the capability gate set (startup, an upgrade or a rollback of VictoriaLogs): the old and new release, the gates turned on and off, the epoch and the digest |
| `capability mismatch` | `WARN` | a feature probe finds absent a feature the VictoriaLogs release carries (a member of the pool lacks it, or a patched build); the gate is off |

#### The `request` line

```json
{
  "timestamp": "2026-11-07T10:15:02.411903Z",
  "severity": {"text": "INFO", "number": 9},
  "body": "request",
  "http.route": "/loki/api/v1/query_range",
  "url.path": "/loki/api/v1/query_range",
  "http.request.method": "GET",
  "http.response.status_code": 200,
  "loki.request.type": "query_range",
  "loki.api.system": "loki",
  "proxy.direction": "downstream",
  "event.duration": 412000000,
  "loki.tenant.id": "team-a",
  "loki.query": "sum by (level) (count_over_time({service_name=\"api\"}[5m]))",
  "enduser.id": "grafana-user@example.com",
  "enduser.source": "grafana_user",
  "cache.result": "miss",
  "proxy.duration_ms": 412,
  "proxy.overhead_ms": 61,
  "upstream.calls": 2,
  "upstream.duration_ms": 351,
  "upstream.status_code": 200,
  "upstream.error": false,
  "flow.parse.count": 1,
  "flow.parse.ms": 0,
  "flow.translate.count": 2,
  "flow.translate.ms": 1,
  "flow.cache.lookups": 3,
  "flow.cache.hits": 0,
  "flow.cache.misses": 3,
  "flow.cache.stale": 0,
  "flow.cache.ms": 0,
  "flow.cache.bytes": 0,
  "flow.cache.by_tier": {
    "none": {"hits": 0, "misses": 3, "stale": 0},
    "unknown": {"hits": 0, "misses": 3, "stale": 0}
  },
  "flow.vl.calls": 2,
  "flow.vl.ms": 366,
  "flow.vl.bytes": 18234,
  "flow.proxy.ms": 46,
  "upstream.call_types": 1,
  "upstream.duration_types": 1,
  "proxy.operation_types": 3,
  "proxy.operation_duration_types": 3,
  "client.address": "10.0.0.12",
  "network.peer.address": "10.0.0.7",
  "user_agent.original": "Grafana/12.2.0",
  "grafana.version": "12.2.0",
  "grafana.client.surface": "grafana_loki_datasource",
  "client.surface": "explore",
  "grafana.datasource.version": "13.2.5",
  "enduser.name": "grafana-user@example.com"
}
```

| Field | Meaning |
|---|---|
| `http.route`, `url.path`, `http.request.method`, `http.response.status_code` | the Loki route (the normalized label used by the metrics), the requested path, the method and the status sent |
| `loki.request.type` | the Loki endpoint name (`query_range`, `labels`, `detected_fields`, ...) |
| `loki.api.system`, `proxy.direction` | always `loki` and `downstream` on these lines |
| `event.duration` | request duration in nanoseconds; `proxy.duration_ms` is the same in milliseconds |
| `loki.tenant.id` | the `X-Scope-OrgID` of the request |
| `loki.query` | the LogQL, cut at 200 bytes |
| `enduser.id`, `enduser.source`, `enduser.name`, `auth.source` | who sent the request and how the proxy knows: the user named by `-log-user-header` or the trusted headers of `-metrics.trust-proxy-headers`, otherwise the tenant (`enduser.source` `tenant`) or the client address; capped at 128 bytes, control characters escaped. `auth.source` is only the mechanism (for example `basic_auth`), never the credential. See [Who is loading the proxy or VictoriaLogs](#who-is-loading-the-proxy-or-victorialogs) |
| `client.address`, `network.peer.address`, `user_agent.original` | the forwarded client address, the connection peer and the user agent |
| `grafana.*` | the Grafana version, surface (Explore, Drilldown), source tag and profiles read from the user agent and `X-Query-Tags`, and `grafana.query_tags`, the `X-Query-Tags` header as sent (capped at 256 bytes) when it holds more than the Source tag. `grafana.version` is normalised to `major.minor.patch` (left out when the user agent names none) |
| `client.surface`, `grafana.datasource.version`, `grafana.drilldown.version` | the request's typed client profile (`internal/clientprofile`): the surface, one of `api` (no Grafana header), `explore` (the Explore Source tags `grafana-explore` and `logvolhist`, or a resource call from the Explore page), `drilldown` (the Logs Drilldown Source tag `grafana-lokiexplore-app`, or a resource call from its pages) and `datasource` (any other Grafana request: dashboards, alerting, Grafana 12's untagged Explore query); the Loki datasource plugin version Grafana 13 names in its user agent (`loki/13.2.5`); the Drilldown app version only when a request names it, which no captured Grafana or Drilldown release does. Closed values and normalised versions only: no header text. Only the path class of `X-Grafana-Referer` is read, never kept |
| `cache.result` | the answer-cache outcome of the request: `hit`, `miss`, `shared` (an identical request in flight answered it: no VictoriaLogs call and no reuse of a cached answer) or `bypass` (cache not used). A held failure read from the error cache is a `hit` |
| `proxy.overhead_ms` | the request's duration minus `upstream.duration_ms` and `flow.shared.wait_ms` (never below 0) |
| `upstream.calls`, `upstream.duration_ms`, `upstream.status_code`, `upstream.error` | the requests sent to VictoriaLogs and Loki-compatible backends for this request: how many, their summed time to the response headers, the last status and whether any failed |
| `upstream.call_types`, `upstream.duration_types`, `proxy.operation_types`, `proxy.operation_duration_types` | how many distinct VictoriaLogs request types and proxy-side operations the request used; at `DEBUG` level the maps themselves follow (`upstream.calls_by_type`, `upstream.duration_ms_by_type`, `proxy.operations_by_type`, `proxy.operation_duration_ms_by_type`, keyed `system:type` and `operation:outcome`) |
| `flow.*` | what the request caused, see Query Flow below |

#### Query Flow (`flow.*`)

The `flow` fields answer "how much work did this request cause, and where did
the time go". They are on every `request` and `slow_request` line, and feed
the `loki_vl_proxy_request_phase_seconds` and `loki_vl_proxy_request_fanout`
metrics, which see every request whatever the log sampling.

| Field | Meaning |
|---|---|
| `flow.parse.count`, `flow.parse.ms` | LogQL parses made with the request's context, and their summed time. A lower bound: parses made by helpers that have no request context (the shape probes deeper in a handler) are not counted, and a hit in the parsed-query cache is not a parse |
| `flow.translate.count`, `flow.translate.ms` | LogQL to LogsQL translations (every `translate_query` outcome: `translated`, `cache_hit`, `passthrough`) and their summed time |
| `flow.cache.lookups` | physical cache reads: the answer, window, extent, label and inventory caches and the compatibility cache, each read counted once under the tier that answered. In-process translation-memo lookups are part of `flow.translate.*`, not counted here |
| `flow.cache.hits`, `flow.cache.misses`, `flow.cache.stale` | the lookups by result. `stale` is a read that asks for expired entries (the last known-good answer, used when VictoriaLogs fails) and found one; it counts as stale whatever the entry's remaining TTL, because it is only used after the fresh read missed |
| `flow.cache.ms`, `flow.cache.bytes` | summed lookup time, and the bytes the cache returned on hits and stale reads |
| `flow.cache.by_tier` | per tier (`l1_memory`, `l2_disk`, `l3_peer`, `none`) the `hits`, `misses` and `stale` counts. A read that no tier answered is `none`: it missed every tier it read (a read through every tier consulted all of them); a memory-only miss is `l1_memory`. `unknown` is the earlier name of `none`, written beside it with the same counts: deprecated, removed in the release after the one that added `none`. Read `none` |
| `flow.vl.calls`, `flow.vl.ms`, `flow.vl.bytes` | VictoriaLogs calls, their summed time from sending to the end of the response body (the slow-query definition, so body reading is included), and the decoded response bytes. `upstream.calls` and `upstream.duration_ms` keep their earlier meaning (time to the response headers) |
| `flow.vl.rows` | log rows read from VictoriaLogs raw query bodies (stats and metadata calls return aggregates and add none); always on `slow_request`, on the `request` line only when above 0 |
| `flow.served` | on the `request` line: how the request was served (`cache`, `shared`, `partial`, `vl`, `local`, `error`, `shared_fleet`), as in [VictoriaLogs savings and speedup](#victorialogs-savings-and-speedup) |
| `flow.reuse.recorded`, `flow.reuse.unknown` | on the `request` line, only when the request reused an answer: the answers it reused with a recorded build cost and with an unknown one (each count stops at 255); the shared answers and calls in flight make `flow.served` `shared` or `partial` |
| `flow.proxy.ms` | the request's own time: its duration minus `flow.vl.ms`, `flow.cache.ms` and `flow.shared.wait_ms`, never below 0. It includes the parse and translate time, which are not subtracted |
| `flow.shared.wait_ms` | the time the request waited for identical work in flight: an identical request it joined, or a VictoriaLogs call another request made. Written only when the request waited. It is neither the request's VictoriaLogs time nor the proxy's |
| `flow.inventory.listings`, `flow.inventory.memory`, `flow.inventory.buckets_cached`, `flow.inventory.buckets_revalidated`, `flow.inventory.buckets_scanned`, `flow.inventory.edges` | only on a request whose label or label values listing the metadata inventory split into time buckets: the listings it planned, how many of them were answered from memory with no VictoriaLogs call, and the pieces of the others: day, hour, 5-minute and minute buckets read from the cache, confirmed by a row count, or read from VictoriaLogs (a piece a covering hour made the listing read again counts here too), and the unaligned edges, read from VictoriaLogs on every listing. A slow first `/labels` of a window shows its cost here: `buckets_scanned` and `edges` are its VictoriaLogs listing calls, besides the row counts of the scanned buckets |
| `flow.inventory.slowest_scan_ms`, `flow.inventory.slowest_edge_ms`, `flow.inventory.slowest_count_ms`, `flow.inventory.slowest_slot_wait_ms` | only on a request whose inventory listings read at least one piece from VictoriaLogs: the slowest bucket scan, unaligned edge and row count (one bucket's, or one call counting a run of hours) of the request, and its longest wait for a slot of `-metadata-inventory-max-concurrent-reads` before a scan, in milliseconds (`0` for a kind it did not read). A listing behind a slow VictoriaLogs costs about one slowest piece per round of calls, so a slow label picker shows here which kind of call it waited for, and a large slot wait shows the replica's read bound queued it. Every scan, edge and count is also observed in `loki_vl_proxy_internal_operation_duration_seconds` with `operation="metadata_inventory_piece"` and `outcome` `scan`, `edge` or `count`; slot waits over 1 ms are `operation="metadata_inventory_read_admission"` with `outcome="waited"` |

Times are sums of the calls' own times. When a request runs calls in parallel
(a split query, a metadata fan-out) `flow.vl.ms` and `flow.cache.ms` add up to
more than the request lasted, and `flow.proxy.ms` is then an estimate (0 when
the calls outlast the request).

How to read it:

- A refresh answered from the cache shows `flow.cache.hits` above 0 and
  `flow.vl.calls` 0, with `flow.cache.bytes` the size of the answer served.
- A cold request shows `flow.cache.misses` and then `flow.vl.calls`; if
  `flow.vl.ms` is most of `proxy.duration_ms` the time is VictoriaLogs', if
  `flow.proxy.ms` is, the proxy's (merging, post-processing).
- A cold label value request can finish with one VictoriaLogs query and
  no inventory listing. The proxy groups a limited number of rows to
  verify stream labels or stored service names. Detailed history counts
  that query under `raw`. If it cannot prove the full set, the request
  can also show further probes or a `listing_inventory` operation.
  Compare total calls and bytes across both pools. An absent inventory
  estimate alone does not mean a cache hit.
- A request that joined an identical request in flight shows
  `cache.result` `shared`, `flow.vl.calls` 0 and `flow.shared.wait_ms` about
  its duration: it waited for the other request's VictoriaLogs calls. It is
  not cache reuse, and its wait is not proxy time.
- Many `flow.cache.lookups` for one request with `l2_disk` or `l3_peer` hits
  mean the answer was assembled from stored pieces (extents, windows) and
  that the disk or the fleet answered it.
- `flow.parse.count` is small by construction (see its row): use it to see
  whether a handler parses a query again, not as a total of the parser's work.

#### The `slow_request` line

```json
{
  "timestamp": "2026-11-07T10:20:41.007120Z",
  "severity": {"text": "WARN", "number": 13},
  "body": "slow_request",
  "http.route": "/loki/api/v1/query_range",
  "loki.request.type": "query_range",
  "loki.api.system": "loki",
  "proxy.direction": "downstream",
  "http.response.status_code": 200,
  "event.duration": 4210000000,
  "slow.threshold_ms": 3000,
  "loki.tenant.id": "team-a",
  "loki.query": "sum by (level) (count_over_time({service_name=\"api\"} | json [5m]))",
  "cache.result": "miss",
  "upstream.calls": 2,
  "upstream.duration_ms": 4102,
  "flow.parse.count": 1,
  "flow.parse.ms": 0,
  "flow.translate.count": 1,
  "flow.translate.ms": 1,
  "flow.cache.lookups": 3,
  "flow.cache.hits": 1,
  "flow.cache.misses": 2,
  "flow.cache.stale": 0,
  "flow.cache.ms": 1,
  "flow.cache.bytes": 2048,
  "flow.cache.by_tier": {
    "l1_memory": {"hits": 1, "misses": 0, "stale": 0},
    "none": {"hits": 0, "misses": 2, "stale": 0},
    "unknown": {"hits": 0, "misses": 2, "stale": 0}
  },
  "flow.vl.calls": 2,
  "flow.vl.ms": 4180,
  "flow.vl.bytes": 912340,
  "flow.vl.rows": 0,
  "flow.proxy.ms": 29,
  "vl.account_id": "10",
  "vl.project_id": "0",
  "enduser.id": "alice@example.com",
  "enduser.source": "grafana_user",
  "enduser.name": "alice@example.com",
  "grafana.client.source_tag": "grafana-lokiexplore-app",
  "grafana.client.surface": "grafana_drilldown",
  "proxy.steps": [
    {"kind": "cache", "at_ms": 0, "tier": "none", "result": "miss", "bytes": 0, "duration_ms": 0},
    {"kind": "rewrite", "at_ms": 0, "from": "sum by (level) (count_over_time({service_name=\"api\"} | json [5m]))",
     "to": "sum by (level) (count_over_time({service_name=\"api\"} | json | drop __error__ [5m]))"},
    {"kind": "operation", "at_ms": 1, "operation": "translate_query", "outcome": "translated", "duration_ms": 1},
    {"kind": "upstream", "at_ms": 2, "route": "/select/logsql/stats_query_range",
     "query": "{service_name=\"api\"} | unpack_json | stats by (_time:5m, level) count() c",
     "window": "start=1794000000 end=1794003600 step=300", "status": 200, "bytes": 640112, "outcome": "eof", "duration_ms": 2301},
    {"kind": "upstream", "at_ms": 2305, "route": "/select/logsql/stats_query_range",
     "query": {"same_as_step": 3}, "window": "start=1793996400 end=1794000000 step=300",
     "status": 200, "bytes": 272228, "outcome": "eof", "duration_ms": 1879}
  ]
}
```

| Field | Meaning |
|---|---|
| `http.route`, `loki.request.type`, `http.response.status_code`, `event.duration`, `loki.tenant.id`, `cache.result`, `upstream.calls`, `upstream.duration_ms` | as on the `request` line |
| `slow.threshold_ms` | the `-slow-query-threshold` that was crossed |
| `loki.query` | the LogQL as received: its text up to 8 KB, or its `sha256:` hash and length with `-slow-query-log-raw-queries=false` |
| `flow.*` | as on the `request` line: what the request cost, with `flow.vl.calls`, `flow.vl.ms`, `flow.vl.bytes` and `flow.vl.rows` its VictoriaLogs cost |
| `enduser.*`, `grafana.*` | who ran it and from which Grafana app, as on the `request` line |
| `vl.account_id`, `vl.project_id` | the VictoriaLogs tenant the tenant's queries go to (its `-tenant-map` entry, the numeric org itself, or `0`/`0` for the default tenant); `vl.tenant_label` instead names the field of `-tenant-label` routing. Absent for a multi-tenant request (`a\|b`, whose `slow_upstream_request` lines carry each tenant's) and a refused one |
| `proxy.steps` | the request's steps, listed as they started, each with `at_ms` (the offset from the request's start); at most 64 |
| `proxy.steps_dropped` | steps beyond the limit that were counted, not kept (only present when above 0); at most 16 of the 64 are cache steps, so a request that reads the cache many times keeps room for its VictoriaLogs calls |

Each step has a `kind`:

| `kind` | Fields |
|---|---|
| `upstream` | one VictoriaLogs call: `route` (the VictoriaLogs path), `query` (the LogsQL), `window` (`start`, `end`, `step` as sent), `status`, `bytes` (decoded body bytes), `outcome` (`eof`, `closed`, `canceled`, `timeout`, `error`), `duration_ms` (to the end of the body) |
| `operation` | a proxy-side operation or route decision: `operation`, `outcome`, `duration_ms` (for example `patterns_state`, `json_metric_evaluator` with `vl_stats_buckets/pushdown` or `raw_rows/probe`, `translate_query`, `service_name_stream_route` with `narrowed`, `violation`, `proof_failed`, `narrowed_read_failed`, `narrowed_read_refused`, `proof_bound` or `remembered_violation`: see [service_name stream filter](configuration.md#service_name-stream-filter)) |
| `rewrite` | a handler rewrote the request's LogQL: `from`, `to` |
| `cache` | one cache lookup: `tier` (`l1_memory`, `l2_disk`, `l3_peer` or `none` when no tier had it), `result` (`hit`, `miss`, `stale`), `bytes` returned, `duration_ms` |

A query appears once on a line: a step repeating an earlier query holds
`{"same_as_step": N}` naming the step that has it, and past a line budget of
32 KB a query is its `sha256:` hash. `proxy.steps_dropped` is the number of
steps (of any kind) not kept.

#### The `slow_upstream_request` line

```json
{
  "timestamp": "2026-11-07T10:20:40.998774Z",
  "severity": {"text": "WARN", "number": 13},
  "body": "slow_upstream_request",
  "http.route": "/select/logsql/stats_query_range",
  "loki.api.system": "vl",
  "proxy.direction": "upstream",
  "http.response.status_code": 200,
  "event.duration": 2301000000,
  "slow.threshold_ms": 2000,
  "loki.tenant.id": "team-a",
  "vl.query": "{service_name=\"api\"} | unpack_json | stats by (_time:5m, level) count() c",
  "vl.window": "start=1794000000 end=1794003600 step=300",
  "vl.body_bytes": 640112,
  "vl.body_outcome": "eof",
  "vl.account_id": "10",
  "vl.project_id": "0",
  "enduser.id": "alice@example.com",
  "enduser.source": "grafana_user",
  "enduser.name": "alice@example.com",
  "grafana.client.source_tag": "grafana-lokiexplore-app",
  "grafana.client.surface": "grafana_drilldown",
  "http.parent_route": "/loki/api/v1/query_range"
}
```

| Field | Meaning |
|---|---|
| `http.route` | the VictoriaLogs path |
| `http.response.status_code`, `event.duration` | the VictoriaLogs status and the call's duration in nanoseconds, to the end of its body |
| `slow.threshold_ms` | the `-slow-upstream-threshold` that was crossed |
| `vl.query`, `vl.window` | the LogsQL (text up to 8 KB, or its hash) and the `start`, `end`, `step` it was sent with |
| `vl.body_bytes`, `vl.body_outcome` | decoded body bytes and how the body ended (`eof`, `closed`, `canceled`, `timeout`, `error`) |
| `http.parent_route` | the client route the call served |
| `loki.tenant.id`, `vl.account_id`, `vl.project_id`, `vl.tenant_label` | the tenant the call ran for and its VictoriaLogs tenant, as on `slow_request` |
| `enduser.*`, `grafana.*` | the caller of the client request the call served. A call shared by coalesced identical requests, or started by one and reused by others, runs in the context of the request that started it and names that caller |
| `proxy.background` | `true` when the call outlived its request (a background build); such a call is in no request's trace |

### Log Sources

The proxy writes structured logs for:

- request lifecycle and status
- query translation and backend request flow
- tail/WebSocket behavior
- delete audit events
- cache warmer and disk cache internals
- OTLP export failures

### Adaptive Log Sampling

At low traffic (below `-log-rate-threshold`, default 10 req/s), every request is
logged individually for easy debugging. When traffic exceeds the threshold, the
proxy switches to a summary mode:

- **OK traffic (2xx/3xx)**: individual request logs are suppressed. A periodic
  summary is printed every `-log-stats-interval` (default 10s) with total
  requests, error count, average/max latency, and cache hit rate.
- **Errors (4xx/5xx)**: always logged. At high error rates, repeated status codes
  are collapsed into digest lines (e.g., "429 x312 in last 10s") instead of one
  line per request.

This keeps logs useful for troubleshooting without flooding pipelines during
normal traffic.

| Flag | Default | Effect |
|---|---|---|
| `-log-buffered` | `true` | Write logs in the background for lower request latency |
| `-log-rate-threshold` | `10` | Req/s above which OK logs become periodic summaries |
| `-log-stats-interval` | `10s` | How often to print the request statistics summary |

### Slow Queries

A client request taking at least `-slow-query-threshold` (default `3s`) and a
single VictoriaLogs call taking at least `-slow-upstream-threshold` (default
`2s`, to the end of its response body) are logged at `WARN` whatever the
sampling above, and counted in `loki_vl_proxy_slow_requests_total`:

- `slow_request`: the route, status, duration, tenant, the LogQL, cache
  result, the `flow.*` fields (what the request caused) and `proxy.steps`, the request's steps in order, each with its
  offset from the request's start (`at_ms`): every VictoriaLogs call
  (`upstream`: route, LogsQL, window, status, bytes, outcome, duration), every
  proxy-side operation or route decision (`operation`: e.g. `patterns_state`,
  `json_metric_evaluator` with `vl_stats_buckets/pushdown` or
  `raw_rows/probe`, with its outcome and duration), and every rewrite of the
  LogQL (`rewrite`: from, to), and every cache lookup (`cache`: tier, result,
  bytes, duration; at most 16, so they leave room for the calls). At most 64
  steps; `proxy.steps_dropped` counts the rest. Live tail is never a slow
  request. The Log line reference above lists every field with an example.
- `slow_upstream_request`: the VictoriaLogs route, LogsQL, window, body bytes
  and outcome, duration and the client route it served (`http.parent_route`);
  `proxy.background=true` marks a call that outlived its request (a background
  build).

The defaults come from measured timings: 3s is the 99th percentile of the
weekly A/B benchmark's cold first loads, 2s rarer than 1 in 50 VictoriaLogs
calls on the compose stack (98th percentile over 24h of heavy Drilldown use,
timed to headers; above the 99.9th timed to the end of their bodies).

| Flag | Default | Effect |
|---|---|---|
| `-slow-query-threshold` | `3s` | Client request duration at or over which it is slow; `0` turns it off |
| `-slow-upstream-threshold` | `2s` | VictoriaLogs call duration (to the end of its body) at or over which it is slow; `0` turns it off |
| `-slow-query-log-raw-queries` | `true` | Slow lines carry the queries' text (capped at 8 KB); `false` carries their sha256 and length |
| `-slow-query-log-level` | `warn` | Level of the slow lines: `warn`, `info`, `debug` (written only when `-log-level` lets it through), or `off` (no lines and no trace; the metric still counts) |
| `-log-compact` | `false` | Fewer lines for the same facts: one `slow_request` line, with every `request` field, for a slow request that succeeds; `WARN` on one `upstream_request` line for a background call that ended by cancel or timeout; `DEBUG` for a routine `upstream_request` line. See [Logging](logging.md#options-that-write-fewer-lines) |

### Who is loading the proxy or VictoriaLogs

Every line that reports a query (`request`, `upstream_request`, `slow_request`,
`slow_upstream_request`) names its caller: the user (`enduser.id`,
`enduser.source`, `enduser.name`), the tenant (`loki.tenant.id`, and on the slow
lines the VictoriaLogs `vl.account_id`/`vl.project_id` or `vl.tenant_label`)
and the Grafana app (`grafana.client.source_tag`, `grafana.client.surface`, and
`grafana.query_tags`, all of `X-Query-Tags`, when it holds more than the Source
tag). The slow lines also carry what the request cost: `flow.vl.calls`,
`flow.vl.ms`, `flow.vl.bytes` and `flow.vl.rows` on `slow_request`;
`event.duration` and `vl.body_bytes` on `slow_upstream_request`. One line
answers "who did this and what did it cost".

The caller is resolved once per request, by the first line that names it (or
by the callers view), and shared by the request's later lines, such as one
`upstream_request` per VictoriaLogs call.

#### Grafana user identity

Every option that decides who a request is attributed to, with its default:

| Option | Default | Effect |
|---|---|---|
| Grafana `[dataproxy] send_user_header` (`GF_DATAPROXY_SEND_USER_HEADER`) | `false` | Grafana adds `X-Grafana-User: <login>` to the datasource requests it proxies. Only signed-in users get the header: requests of anonymous users carry none, and are logged under their tenant |
| `-log-user-header` | (empty: off) | The header named here (for example `X-Grafana-User`) is the user on the log lines and in `/debug/queries`. Never a metric label, never sent to VictoriaLogs, never part of a cache key |
| `-log-user-header-trusted-cidrs` | (empty: every peer) | The TCP peers (CIDRs or addresses) allowed to send that header; other peers' requests are logged under their tenant |
| `-metrics.trust-proxy-headers` | `false` | Trusts `X-Grafana-User`, `X-Forwarded-User`, `X-Webauth-User` and `X-Auth-Request-User` (first one set wins) as the user, and `X-Forwarded-For` as the client address. It also labels the per-client metrics with that user (below), forwards those headers and `X-Forwarded-Proto`, `X-Forwarded-Host`, `X-Real-Ip`, `Forwarded` to VictoriaLogs, and makes them part of every cache key |
| `-metrics.export-sensitive-labels` | `false` | Exports the per-tenant and per-client metrics at all |
| `-metrics.max-tenants`, `-metrics.max-clients` | `256`, `256` | Distinct tenant and client label values kept before the rest become `__overflow__` |
| `-server.query-analytics-mode` | `off` | Basic enables the counters. Detailed also enables query history. |
| `-server.enable-query-analytics` | `false` | Serves `/debug/queries`, with the callers view |

Which identity a line names, in order: the `-log-user-header` value from a
trusted peer; else, with `-metrics.trust-proxy-headers`, the first trusted user
header (`enduser.source` `grafana_user`, `forwarded_user`, `webauth_user`,
`auth_request_user`); else the tenant (`X-Scope-OrgID`, `enduser.source`
`tenant`); else the client address (`remote_addr`, or `forwarded_for` with
`-metrics.trust-proxy-headers`).

Where the user appears:

- the `request`, `upstream_request`, `slow_request` and `slow_upstream_request`
  lines (`enduser.id`, `enduser.source`, `enduser.name`);
- `/debug/queries` (`callers`: top callers and recent requests).

Where it never appears: metric labels under `-log-user-header`, and no
`loki_vl_proxy_tenant_*` metric at all. The one exception is the older
`-metrics.trust-proxy-headers`: with `-metrics.export-sensitive-labels` also on,
the `client` label of the `loki_vl_proxy_client_*` metrics is the trusted user
(at most `-metrics.max-clients` values, then `__overflow__`). Leave that pair
off when users must stay out of metrics.

Spoofing: every one of these headers is written by the client. Trust them only
when the proxy is reachable from Grafana or an authenticating gateway alone
(a network policy, or `-log-user-header-trusted-cidrs` set to their addresses):
any other client can put any name in them. `-metrics.trust-proxy-headers` has
no address check of its own.

#### Who ran this query

Without a user header the caller is the tenant (`enduser.source` `tenant`).
To name the Grafana user:

1. Grafana sends the logged-in user in `X-Grafana-User` when its data proxy is
   told to:

   ```ini
   [dataproxy]
   send_user_header = true
   ```

   (`GF_DATAPROXY_SEND_USER_HEADER=true` in a container). The Loki datasource
   must use `access: proxy` (the default).

2. The proxy logs that header as the user:

   ```bash
   -log-user-header=X-Grafana-User
   -log-user-header-trusted-cidrs=10.0.0.0/8   # where Grafana, or the load balancer in front of the proxy, connects from
   ```

   With Helm:

   ```yaml
   observability:
     queryUser:
       header: X-Grafana-User
       trustedCIDRs: "10.0.0.0/8"
   ```

`-log-user-header` names the user in the logs and `/debug/queries` only. It
never labels a metric (users are unbounded), is never sent to VictoriaLogs and
is never part of a cache key, so two users opening the same dashboard share its
cached answers. `-metrics.trust-proxy-headers=true` also names the user, but it
additionally labels the per-client metrics with it (with
`-metrics.export-sensitive-labels`), forwards the user headers to VictoriaLogs,
and makes the user part of every cache key, so each user's requests are cached
and sent to VictoriaLogs separately. Prefer `-log-user-header` unless
VictoriaLogs needs the user.

The header is sent by the client, so anyone who can reach the proxy can write
any name in it. `-log-user-header-trusted-cidrs` accepts it only from the
listed peers. The peer is the TCP connection's address (Grafana itself, or the
last load balancer in front of the proxy), never `X-Forwarded-For`, which the
client writes. A request from another peer, or without the header, is logged
under its tenant. Either way the value is capped at 128 bytes (`...` marks the
cut) and its control characters (C0, DEL, C1, U+2028, U+2029) and invalid UTF-8
are escaped as `\uNNNN` / `\xNN`, so a name cannot forge a log line or a field.

A slow Drilldown request by a Grafana user, and the VictoriaLogs call it made:

```json
{"severity": {"text": "WARN"}, "body": "slow_request", "http.route": "/loki/api/v1/query_range",
 "http.response.status_code": 200, "event.duration": 4210000000, "slow.threshold_ms": 3000,
 "loki.tenant.id": "team-a", "vl.account_id": "10", "vl.project_id": "0",
 "enduser.id": "alice@example.com", "enduser.source": "grafana_user", "enduser.name": "alice@example.com",
 "grafana.client.source_tag": "grafana-lokiexplore-app", "grafana.client.surface": "grafana_drilldown",
 "loki.query": "sum by (level) (count_over_time({service_name=\"api\"} | json [5m]))",
 "flow.vl.calls": 2, "flow.vl.ms": 4180, "flow.vl.bytes": 912340, "flow.vl.rows": 0, "proxy.steps": ["..."]}
{"severity": {"text": "WARN"}, "body": "slow_upstream_request", "http.route": "/select/logsql/stats_query_range",
 "event.duration": 2301000000, "vl.body_bytes": 640112, "loki.tenant.id": "team-a", "vl.account_id": "10",
 "vl.project_id": "0", "enduser.id": "alice@example.com", "enduser.source": "grafana_user",
 "grafana.client.source_tag": "grafana-lokiexplore-app", "http.parent_route": "/loki/api/v1/query_range",
 "vl.query": "{service_name=\"api\"} | unpack_json | stats by (_time:5m, level) count() c"}
```

The same request without a user header names the tenant:
`"enduser.id": "team-a", "enduser.source": "tenant"`.

#### The heaviest callers: `/debug/queries`

With `-server.enable-query-analytics`, `/debug/queries` (an admin route: on
the loopback `-admin-listen` listener, or behind `-server.admin-auth-token`)
adds a `callers` object next to the top queries:

```json
"callers": {
  "window_seconds": 1800,
  "since": 1794000000000,
  "callers": 2,
  "overflowed": false,
  "top_by_vl_ms": [
    {"tenant": "team-a", "user": "alice@example.com", "user_source": "grafana_user",
     "last_grafana_source": "grafana-lokiexplore-app", "last_seen": 1794000912000,
     "requests": 41, "errors": 0, "slow": 3, "duration_ms": 52310,
     "vl_calls": 96, "vl_ms": 48712, "vl_bytes": 182334112, "vl_rows": 0}
  ],
  "top_by_vl_bytes": ["..."],
  "recent_requests": [
    {"time": 1794000912000, "tenant": "team-a", "user": "alice@example.com", "user_source": "grafana_user",
     "grafana_source": "grafana-lokiexplore-app", "surface": "drilldown", "grafana_version": "13.3.1",
     "datasource_version": "13.2.5", "endpoint": "query_range", "route": "/loki/api/v1/query_range",
     "status": 200, "query": "sum by (level) (count_over_time({service_name=\"api\"} | json [5m]))",
     "requests": 1, "errors": 0, "slow": 1, "duration_ms": 4210, "vl_calls": 2, "vl_ms": 4180,
     "vl_bytes": 912340, "vl_rows": 0}
  ]
}
```

- `top_by_vl_ms` and `top_by_vl_bytes`: the 20 callers (tenant and user) that
  cost VictoriaLogs the most time and bytes over the window, with their
  requests, errors (status 400 and above), slow requests, time and VictoriaLogs
  calls, time, bytes and rows.
- `recent_requests`: the 256 most recent client requests, newest first, each
  with its caller, its client profile (`surface`, `grafana_version`,
  `datasource_version`, `drilldown_version`; see the request line fields),
  route, status, query (first 512 bytes) and cost.
- `?tenant=team-a` and `?user=alice@example.com` keep the callers and requests
  of that tenant or user (exact match; both may be given). The top-query lists
  above them are not filtered.

The window is two halves of 15 minutes: the lists cover between 15 and 30
minutes of traffic (`since` is the oldest). Memory is bounded: at most 1000
callers per half (the rest are summed under one `__overflow__` caller, and
`overflowed` turns true) and 256 recent requests. The view is per replica and
in memory; query each replica, or use the per-tenant metrics below for a
fleet-wide view. Live tail is left out (it lasts as long as the client keeps
it open).

#### Which queries reuse cache?

Select `-server.query-analytics-mode` at startup.

| Mode | Query and backend counters | Query tracker and admin history |
|---|---|---|
| `off` (default) | None | Disabled |
| `basic` | All six | Disabled |
| `detailed` | All six | Enabled |

Only detailed mode exposes `/debug/queries`. Protect it on the admin listener.
It can retain full LogQL for up to 10,000 fingerprints and a separate recent
history. Off and basic skip fingerprinting and retention in the analytics tracker.
Basic counts primary and cold attempts together, including retries, without
keeping per-request backend details. Read age, elapsed time and response bytes
remain available by backend in the aggregate age metrics.
Request logs, tracing, normal caches and other metrics have independent settings.
In detailed mode, recent requests can include `visibility.primary.operations`
and `visibility.cold.operations`. Each list groups attempts by the work that
started them. `listing_direct` reads a listing directly, `listing_inventory`
uses the segmented inventory and `listing_warm` identifies observed warm-up
reads. A count probe inside a listing belongs to that listing. Other attempts
use the backend kind (`raw`, `stats`, `metadata` or `other`). These groups
do not identify the planner route or the individual query.

Each group reports `calls` including retries, `errors`, consumed
`response_bytes` and summed `duration_us`. Overlapping attempts can exceed
wall time. Calls count at dispatch. The other fields reflect attempts
completed by the request snapshot. Groups with zero calls are omitted.
A cache-only request can therefore have no operations. No operation names
are added to exported metric labels.

When a request plans a segmented metadata listing, detailed history also
includes `visibility.inventory`. The proxy estimates the work before checking
coverage. It assumes one listing call per original piece (including edges)
and one count per contiguous run of eligible hour or day buckets. A plan
for six complete hours can therefore have six pieces and one count run.

| Field | Meaning |
|---|---|
| `listings`, `pieces`, `edges` | Original plans and their pieces. Edges are included in pieces. |
| `count_runs` | Expected count calls if batching succeeds. |
| `empty_cache_calls` | Pieces plus count runs, assuming an empty inventory. |
| `resident_buckets` | Original buckets with an unexpired local memory key before the listing runs. |
| `missing_count_runs` | Contiguous eligible count runs after skipping those keys. |
| `memory_model_calls` | Pieces minus resident buckets plus missing count runs. |
| `memory_model_delta` | Observed attempts minus the memory model. |
| `observed_calls` | Attempts attributed to `listing_inventory` across primary and cold pools. |
| `memory_listings` | Entire listings answered by the inventory memory shortcut. |
| `cached_buckets`, `revalidated_buckets` | Pieces served from cache or confirmed by a count. |
| `scanned_buckets`, `read_edges` | Bucket scans including rereads, and unaligned edge reads. |
| `call_delta` | Observed minus estimated. Negative means fewer attempts than the empty-inventory model. |

The memory model checks local keys without promoting them or updating hit
counters. It assumes resident entries are usable. The executor can still
require confirmation or a rescan. Disk and peer hits can reduce attempts
below this prediction. An edge always counts as a read in both models.

The bucket and edge counters from execution describe completed work. A covering bucket may
replace several planned pieces, and a shared fill may serve several callers.
Do not infer a hit ratio by dividing these counters by the original plan size.

For example, a recent six-hour window may need just one confirmation on a
repeat, giving a delta of −6. Cache reuse, coalescing, concurrent fills,
errors and retries can all change the delta. A negative value alone does
not prove a cache hit. Check the response status and read path first.
A final answer cache hit can skip inventory planning entirely. In that case
there is no estimate. The model issues no reads and does not select a route.

The legacy `-server.enable-query-analytics=true` selects detailed and false
selects off. Use one flag. Conflicting explicit values fail startup.

The
operator dashboard shows the read mix and a family table for the selected
interval. Start with high-volume families with high attempts per request.
Compare mean client latency with the same window and refresh schedule. A hit
on an inexpensive metadata lookup can accompany an expensive data read.

| Observed read path | Cache use | Local primary or cold HTTP attempts |
|---|---|---|
| `cache_only` | yes | zero |
| `cache_and_backend` | yes | one or more |
| `backend_only` | none observed | one or more |
| `no_observed_read` | none observed | zero |

Check `served` separately for successful cache answers, shared work, peer
answers, partial reuse, local answers and errors. A failed request may have
used both sources. A waiter may share work performed on another replica.
`cache_result` records the request cache outcome. Lookup hits, misses,
stale entries, bytes and time include intermediate lookups.

The Docker compatibility job (`core`) shows request costs and Loki matches
in its GitHub Actions summary and uploads `e2e-query-visibility`. A missing
or duplicate combination of shape, lowering mode and phase fails the job.
Each JSON line records a first read, exact repeat, one-minute shift or
limit rejection for
`labels`, `label_values` or `sum(count_over_time(...[5m]))` with query-plan
lowering on and off. The successful cases use a one-hour window. The
32-day control exceeds the metadata range limit or the metric resolution
limit at a 60-second step. It must return Loki’s HTTP 400, Content-Type and
complete error body byte for byte with zero cache hits and backend calls.
Check `loki_match` for this comparison or, on success, the HTTP status
and nonempty ordered JSON result excluding execution stats. Compare
`visibility.duration_us`, `cache_hits`, and the `calls` and `response_bytes`
under `primary` and `cold`. An exact repeat must use only cache. The test
also checks that adding one attempt to a copy of that observation fails.
Timings and shifted read paths are diagnostic. The artifact excludes
queries and caller identities.

To run against the local compatibility stack, use
`go test -tags=e2e -count=1 -v -run '^TestCompat_QueryVisibility$' ./test/e2e-compat/`.
The default target is the analytics-enabled proxy on localhost port 13110.
Set `PROXY_QUERY_VISIBILITY_OFF_URL` to an isolated local lowering-off
instance and `LVP_QUERY_VISIBILITY_PROOF` to an output file for both modes.

Prometheus and OTLP expose `loki_vl_proxy_query_read_path_total`,
`loki_vl_proxy_query_backend_attempts_total` and
`loki_vl_proxy_query_elapsed_milliseconds_total` by `family` and `read_path`.
With analytics enabled, these six counters add at most **624 series per replica**
before external scrape labels. Each exporter uses the same fixed combinations.
The three query counters use 45 families and four read paths (540 series).
Three backend counters use two backend roles and 14 age bands (84 series).
These series start at zero. Unrecognized functions use `unknown`.
Tenant IDs, selector text, request sources, individual labels and exact durations
never extend these sets. Keep these details out of metric labels when forwarding
logs. Use the protected request history to investigate individual callers.
Scrape before traffic and again afterwards so rates include newly used paths.
Family is the metadata endpoint or the range function (mixed for distinct
range functions), falling back to the root expression. The twelve time-window
endpoints are covered. Live tail is excluded. No user or query text is a label.

The [Helm example](https://github.com/ReliablyObserve/loki-vl-proxy/blob/main/charts/loki-vl-proxy/README.md#query-analytics)
selects basic mode. Both enabled modes record all requests in scope.
There is no analytics sampling rate. Trace sampling, log
sampling and the tenant and client label caps leave these counters unchanged.

To reduce scrape work, increase the scrape interval and keep
`-server.metrics-max-concurrency=1`. To omit the 84 backend age series
from Prometheus storage, add this rule under the existing ServiceMonitor
settings. This removes data from the age panels. The proxy still collects
and serves the counters and OTLP export is unaffected.

```yaml
serviceMonitor:
  metricRelabelings:
    - sourceLabels: [__name__]
      regex: loki_vl_proxy_backend_age_.*
      action: drop
```

For a closer look, inspect `callers.recent_workloads` on `/debug/queries`.
Groups split the filtered 256-request replica history by endpoint, surface,
root and range function, distinct functions in traversal order, explicit step,
selector range, window and start age bands, serving class and read path.
Check sample counts alongside nearest-rank p50 and p95 in microseconds.
These summaries expire with the ring. For longer comparisons retain sampled
JSON request lines with `loki_vl_proxy.read_path`, `loki_vl_proxy.query_functions`
and the other flat analytics fields in a restricted log store.

Each recent request's `visibility` includes the original requested bounds
as ages, window, explicit step and grid size when known, AST depth and node
count, lookback, queue time, response size and separate `primary` and `cold`
attempts. A missing parsed expression gives `unknown`. Opaque operands may
hide nested functions. Existing `vl_calls` counts logical calls. Transport
attempts include retries of instrumented GET and POST select reads.
Within each backend, `duration_us` measures transport time through body
consumption. `reported_us` sums valid `Vl-Request-Duration-Seconds` headers
across `reported_durations` attempts. A count of zero means unavailable.
Durations
may overlap. Late completions can update counters after the request snapshot.

#### How far back do backend reads reach?

The `loki_vl_proxy_backend_age_` counters ending in `reads_total`,
`response_bytes_total` and `duration_milliseconds_total` split work by
`backend` and `start_age`. Age at dispatch uses inclusive upper limits
of 1h, 6h, 1d, 3d, 7d, 14d, 30d, 60d, 90d, 180d and 365d, then over 365d.
Check unknown and future starts separately. Each attempt contributes its
entire consumed response body size to one band when it ends.

Compare the overlapping >7, >14, >30 and >90 day dashboard thresholds
over a representative cycle including incident searches. A broad read
may touch many recent partitions. The cold backend can use any storage.
To choose a disk cutoff, combine these measurements with actual partition
access, disk I/O, object GETs, retrieved bytes and tail latency under load.
Scanned chunks, series, rows and bytes cannot be inferred from transport
bytes, returned rows or Loki-compatible estimates. The observer never
issues a second query or changes retention.

#### Per-tenant cost metrics

With `-metrics.export-sensitive-labels`, like the other tenant metrics,
`loki_vl_proxy_tenant_vl_calls_total`, `loki_vl_proxy_tenant_vl_duration_seconds_total`,
`loki_vl_proxy_tenant_vl_response_bytes_total` and `loki_vl_proxy_tenant_vl_rows_total`
count what each tenant's client requests cost VictoriaLogs (`tenant` label,
bounded by `-metrics.max-tenants`). The heaviest tenant over the last hour:

```promql
topk(5, sum by (tenant) (rate(loki_vl_proxy_tenant_vl_duration_seconds_total[1h])))
```

No metric is labelled by user: users stay in the logs and `/debug/queries`.

| Flag | Default | Effect |
|---|---|---|
| `-log-user-header` | (empty) | Header naming the user who ran a query, for the logs and `/debug/queries` only (`X-Grafana-User` with Grafana's `send_user_header`) |
| `-log-user-header-trusted-cidrs` | (empty) | Peers (CIDRs or addresses) allowed to send it; empty trusts every peer |
| `-server.enable-query-analytics` | `false` | Serve `/debug/queries`, with the callers view |

### OpenTelemetry Fields Used in Logs

| Field | Meaning |
|---|---|
| `timestamp` | event time |
| `severity.text` / `severity.number` | log severity |
| `body` | message body |
| `component` | internal subsystem (`proxy`, `disk_cache`, `cache_warmer`, `otlp_metrics`) |
| `http.*` / `url.path` | request semantics and normalized route vs actual request path |
| `http.parent_route` | parent downstream route template on upstream child-call logs |
| `event.duration` | request or upstream call duration in nanoseconds |
| `client.address` | remote address |
| `enduser.id` | stable trusted user/client identity when available |
| `enduser.name` | display/login user name from trusted user headers when available |
| `enduser.source` | trusted header source for end-user attribution (`grafana_user`, `forwarded_user`, etc.) |
| `auth.source` | datasource auth mechanism when the request carries Basic-Auth credentials (the principal itself is never logged; separate from `enduser.id`) |
| `cache.result` | compatibility cache result (`hit`, `miss`, `shared`, `bypass`) |
| `proxy.*` | proxy-facing convenience fields such as total request duration and measured proxy overhead |
| `upstream.*` | backend call count, status, and latency |
| `loki.*` | Loki/proxy-specific attributes |

Additional request-scope aggregate fields used for fanout visibility:

| Field | Meaning |
|---|---|
| `loki.parent_request.type` | parent downstream request type on upstream child-call logs |
| `upstream.calls_by_type` | per-parent aggregate map keyed by `<system>:<request_type>` |
| `upstream.duration_ms_by_type` | per-parent aggregate latency map keyed by `<system>:<request_type>` |
| `proxy.operations_by_type` | per-parent aggregate map keyed by `<operation>:<outcome>` for proxy-only work |
| `proxy.operation_duration_ms_by_type` | per-parent aggregate latency map keyed by `<operation>:<outcome>` |

These aggregate map keys are intentionally bounded by route templates and hardcoded operation/outcome enums. They are log fields, not metric labels.

## Metrics

### Export Modes

#### Prometheus Scrape

`/metrics` is not served unless `-server.register-instrumentation=true`. The Helm chart sets it and serves `/metrics` on a dedicated metrics listener (`extraArgs.metrics-listen: ":9091"`, exposed as the `metrics` Service port). A binary without `-metrics-listen` serves `/metrics` on its `-listen` port.

```yaml
scrape_configs:
  - job_name: loki-vl-proxy
    scrape_interval: 15s
    static_configs:
      - targets:
          - loki-vl-proxy:9091
```

#### Scrape label collisions (`endpoint`)

The request, backend, cache-by-endpoint, client and tenant metrics carry an `endpoint` label (`query_range`, `labels`, `select_logsql_query`, ...). A Prometheus Operator `ServiceMonitor` and the `VMServiceScrape` converted from it add a target label with the same name (the Service port name, `metrics`). A scraper keeps its own target label unless told to honour the exposed one: the proxy's value is then stored as `exported_endpoint`, `endpoint` reads `metrics` on every series, and `by (endpoint)` returns one series.

The chart's `ServiceMonitor` sets `honorLabels: true` (`serviceMonitor.honorLabels`, default `true`). The VictoriaMetrics operator copies it into the converted `VMServiceScrape`. A scrape object or scrape config you maintain yourself needs the same setting:

```yaml
# Prometheus / vmagent scrape config
scrape_configs:
  - job_name: loki-vl-proxy
    honor_labels: true
    # ...
---
# VMServiceScrape (or ServiceMonitor: same field)
spec:
  endpoints:
    - port: metrics
      path: /metrics
      honorLabels: true
```

The `overrideHonorLabels` setting of a `Prometheus` or `VMAgent` resource turns it off for every target; the proxy's value then arrives as `exported_endpoint` whatever the scrape object says.

The proxy exposes no `job`, `instance`, `namespace`, `pod`, `service` or `container` label, so honouring its labels changes only `endpoint`. Series without an `endpoint` label of their own (process, runtime, cache-tier metrics) keep the target's `endpoint="metrics"`.

Upgrading a chart install that was scraped without the setting:

- queries, alerts, recording rules and relabeling rules that read `exported_endpoint` find nothing for new samples: read `endpoint` instead;
- queries that selected `endpoint="metrics"` to mean "this proxy" now match only the series without their own `endpoint`: select by `job` instead;
- the affected series start anew under their new labels, so a range that crosses the upgrade shows both names. A query that must span it can use `label_replace`, or `sum by (endpoint, exported_endpoint)`;
- to keep the earlier labels, set `serviceMonitor.honorLabels: false` (the chart dashboard panels and alerts that read `endpoint` then do not work).

#### Histogram buckets

The duration histograms (`loki_vl_proxy_request_duration_seconds`, `backend_duration_seconds`, `tenant_request_duration_seconds`, `client_request_duration_seconds`, `request_phase_seconds`, `internal_operation_duration_seconds`, `window_fetch_seconds`, `window_merge_seconds` and `window_prefilter_duration_seconds`) have the bounds, in seconds, `0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 30, 45, 60, 90, 120` and `+Inf`. A quantile that falls above the highest finite bound reads as that bound, so keep one at or above the longest timeout you wait for (`-backend-timeout` is `120s` by default). A request that ends at a 60 s timeout lands in `le="60"` when it was measured at 60 s or less, and in `le="90"` when it took a little longer.

`-metrics.duration-buckets` (Helm `observability.metrics.durationBuckets`) replaces the list: finite numbers above zero, ascending, at most 32. It applies to `/metrics` and OTLP push. `cache_lookup_seconds`, `peer_cache_fetch_duration_seconds` and the count histograms (`upstream_calls_per_request`, `request_fanout`, `window_count`, `client_query_length_chars`) keep fixed bounds of their own.

Each bound is one series per duration histogram series: per request route, backend route, phase and route, internal operation and outcome, and, with `-metrics.export-sensitive-labels`, per identity and route (the identity families are by far the largest). To spend fewer series, list fewer bounds. Roll a changed list out to every replica before reading quantiles: replicas with different `le` sets do not aggregate correctly.

#### Request traces and log correlation

Set `-otlp-traces-endpoint=http://victoriatraces:10428/insert/opentelemetry/v1/traces`
to send OTLP/HTTP JSON to VictoriaTraces on a private Docker network.
The exporter accepts an empty HTTP 200 acknowledgement from VictoriaTraces.
An OTLP collector with a traces pipeline can also receive these requests. Use HTTPS
across a network. The URL must include a path and cannot include credentials,
a query or a fragment. Trace export is off by default. It is independent of
metrics push and query analytics. Configure authentication to the destination
at the collector. The proxy does not reuse the metrics export headers.

Start with `-otlp-traces-rate=1` on a busy replica. The default admits up
to 10 sampled requests per second per replica. Values from 0 to 1000 are
valid. With a configured endpoint, zero keeps local log correlation and
disables export. Remote sampled requests also count towards the cap. A
valid unsampled parent stays unsampled. The rate limit selects requests
in arrival order, so use metrics for population percentiles.

1. Find a request or slow request line with `trace.sampled=true`. Look
   up its `trace.id` in the trace store. Match `span.id` to the server span.
2. Check the registered HTTP route, status and elapsed time. The attributes
   `proxy.parse.duration_ns`, `proxy.translate.duration_ns`,
   `proxy.cache.duration_ns`, `proxy.shared_wait.duration_ns` and
   `proxy.vl.duration_ns` describe accumulated work. Parallel operations
   overlap. Adding these values can exceed elapsed time.
   `proxy.residual.duration_ns` is an estimate, not process CPU time.
3. Inspect the VictoriaLogs client spans and their matching upstream logs.
   Up to 32 completed calls attach to one request. Check
   `proxy.vl.omitted_spans` for overflow. Background calls that finish
   after the request closes cannot extend the exported trace.

The exporter queues up to 128 request groups. It sends batches of up to
16 groups on a one-second interval or when full. A full queue drops work.
Requests do not wait for the collector. Export has a two-second timeout,
without retries or redirects. Sampling does not guarantee delivery.
Check `trace_export_incomplete` warnings for dropped or rejected groups.
Trace IDs and span IDs belong in log fields and trace context only. Do
not promote them to Prometheus labels or Loki stream labels.

#### OTLP Push

```bash
./loki-vl-proxy \
  -backend=http://victorialogs:9428 \
  -otlp-endpoint=http://otel-collector:4318/v1/metrics \
  -otlp-interval=30s \
  -otlp-compression=gzip \
  -otlp-headers='Authorization=Bearer example-token'
```

If the OTLP endpoint is passed as a collector base URL like `http://collector:4318` or `http://collector:4318/v1`, the proxy normalizes it to `/v1/metrics`.

### OpenTelemetry Resource Attributes for Metrics and Logs

These flags shape OTLP metric resource attributes. Structured logs intentionally do
not duplicate resource attributes per line; keep service identity in collector/OTLP
resource metadata to avoid `message.service.*` duplication in storage.

| Flag | Meaning |
|---|---|
| `-otel-service-name` | `service.name` |
| `-otel-service-namespace` | `service.namespace` |
| `-otel-service-instance-id` | `service.instance.id` |
| `-deployment-environment` | `deployment.environment.name` |

### Request Dimensions

Request-oriented metrics use stable low-cardinality dimensions so dashboards can slice by user-visible API shape without leaking raw paths or query content.

| Dimension | Prometheus scrape | OTLP push | Example |
|---|---|---|---|
| API system | `system` | `loki.api.system` | `loki`, `vl` |
| Direction | `direction` | `proxy.direction` | `downstream`, `upstream` |
| Request type | `endpoint` | `loki.request.type` | `query_range`, `labels`, `patterns` |
| Route template | `route` | `http.route` | `/loki/api/v1/query_range`, `/select/logsql/query` |
| Final status | `status` | `http.response.status_code` | `200`, `429`, `500` |

Downstream routes are the normalized Loki API templates registered by the proxy. Upstream routes are the stable VictoriaLogs or rules/alerts backend path templates used by the proxy itself. Raw request paths and query strings stay in logs, not in metric labels.

Tenant and client metric families are the only intentionally high-cardinality families, and even those are bounded with `-metrics.max-tenants` and `-metrics.max-clients`; excess identities collapse to `__overflow__`.

Histogram helper series (`_bucket`, `_sum`, `_count`) inherit the same label set and cardinality as the parent metric family.

### Cardinality Levels

| Level | Meaning |
|---|---|
| `Low` | no labels or only fixed route templates / small enums (`status`, `direction`, `mode`, `reason`) |
| `Medium` | bounded internal enums that may grow slowly with feature surface but not with traffic shape |
| `High (capped)` | user or tenant identity dimensions; bounded by `-metrics.max-tenants` / `-metrics.max-clients` with `__overflow__` fallback |

### Core Proxy Metrics

All rows below are exposed through Prometheus scrape and OTLP push unless noted otherwise.

| Metric | Type | Labels | Cardinality | Description |
|---|---|---|---|---|
| `loki_vl_proxy_requests_total` | counter | `system`, `direction`, `endpoint`, `route`, `status` | `Low` | all proxied requests, sliced by downstream Loki path or upstream backend path. Downstream also counts the requests the proxy makes to itself (a binary expression's operands, the windows of a split range): for a client error ratio use `loki_vl_proxy_request_outcomes_total` |
| `loki_vl_proxy_request_outcomes_total` | counter | `system`, `direction`, `endpoint`, `outcome` | `Low` | `direction="downstream"`: each client request once, where its answer is complete; `direction="upstream"`: each call to VictoriaLogs (`system="vl"`) or the ruler. `outcome`: `success` (below 400), `client_error` (4xx but 499), `client_canceled` (499: the client went away; for a call, every client of the request did), `proxy_canceled` (499: the proxy stopped a call while its client still waited, such as a read of a request that already failed or the slower of two reads; not an error), `server_error` (5xx) |
| `loki_vl_proxy_upstream_failures_by_origin_total` | counter | `system`, `endpoint`, `status`, `origin` | `Low` | calls to VictoriaLogs or the ruler that ended with a 5xx status (a timeout the proxy answers itself is a 504), by `origin`: `client` (made for a client request) or `background` (the proxy's own work: the stream label names refresh, metadata edge refreshes, query_range window warm-ups, background inventory scans, any call with no client request); it tells a refresh's 504s from the clients' (OTLP: `proxy.origin`) |
| `loki_vl_proxy_request_duration_seconds` | histogram | `system`, `direction`, `endpoint`, `route` | `Low` | end-to-end request latency |
| `loki_vl_proxy_backend_duration_seconds` | histogram | `system`, `direction`, `endpoint`, `route` | `Low` | upstream backend latency only (`system="vl"`, `direction="upstream"`) |
| `loki_vl_proxy_upstream_calls_per_request` | histogram | `system`, `direction`, `endpoint`, `route` | `Low` | number of upstream child requests fanned out under a single downstream request |
| `loki_vl_proxy_cache_hits_total` | counter | none | `Low` | global cache hits. It counts lookups, not requests: a request that waited for an identical request and then read the answer that request stored counts its read here (and in the cache layer hit counters), while its request line says `cache.result` `shared` and it counts in `cache_shared_by_endpoint` |
| `loki_vl_proxy_cache_misses_total` | counter | none | `Low` | global cache misses |
| `loki_vl_proxy_cache_hits_by_endpoint` | counter | `system`, `direction`, `endpoint`, `route` | `Low` | client requests the Loki answer cache answered (the request line's `cache.result="hit"`), once per request; not part of `cache_hits_total`. A request an identical request in flight answered is not a hit: it counts in `cache_shared_by_endpoint` |
| `loki_vl_proxy_cache_misses_by_endpoint` | counter | `system`, `direction`, `endpoint`, `route` | `Low` | client requests the Loki answer cache looked up and missed (`cache.result="miss"`), once per request; requests that do not use it (`bypass`) count in neither |
| `loki_vl_proxy_cache_shared_by_endpoint` | counter | `system`, `direction`, `endpoint`, `route` | `Low` | client requests an identical request in flight answered (`cache.result="shared"`), once per request: no VictoriaLogs call and no reuse of a cached answer, so neither a hit nor a miss |
| `loki_vl_proxy_cache_settled_answers_total` | counter | `endpoint`, `result` | `Low` | requests of a Loki answer class with a settled TTL (`-cache-answer-settled-ttl-<class>`) by what the Loki answer cache did: `hit`, `miss_settled` or `not_settled`; at most 11 x 3 series, exported only once counted ([Settled answers](#settled-answers)) |
| `loki_vl_proxy_cache_freshness_bypass_total` | counter | `endpoint` | `Low` | cached answers a request found but did not serve: the request ended within the near-now window (`-recent-tail-refresh-window`; `-max-metadata-cache-freshness` for labels, label values and series) and the answer was older than `-recent-tail-refresh-max-staleness`, so VictoriaLogs answered; once per lookup whichever tiers held it; Prometheus and OTLP |
| `loki_vl_proxy_request_time_shape_total` | counter | `endpoint`, `end` (`near_now`, `fresh`, `settled`), `start_aligned` (`step`, `minute`, `none`) | `Low` | client requests with a time window, before step alignment: how near now the window ends (`near_now` within the endpoint's near-now window or no end, `fresh` within `-query-range-freshness`, `settled` older) and the grid the start lies on (a multiple of `step`, a whole minute, neither); an instant query's `time` stands for both bounds; 12 endpoints, 108 series; Prometheus and OTLP |
| `loki_vl_proxy_cache_tier_hits_total` | counter | `tier` | `Low` | cache hits per tier (`l0`, `l1_memory`, `l2_disk`, `l3_peer`) |
| `loki_vl_proxy_cache_tier_misses_total` | counter | `tier` | `Low` | cache misses per tier (`l0`, `l1_memory`, `l2_disk`, `l3_peer`) |
| `loki_vl_proxy_cache_tier_requests_total` | counter | `tier` | `Low` | total lookup attempts per tier (`l0`, `l1_memory`, `l2_disk`, `l3_peer`) |
| `loki_vl_proxy_cache_tier_stale_hits_total` | counter | `tier` | `Low` | responses served from an expired TTL entry per tier (`l1_memory`, `l2_disk`, `l3_peer`) |
| `loki_vl_proxy_cache_bytes` | gauge | `tier` | `Low` | stored bytes per cache tier (`l1_memory`, `l2_disk`) |
| `loki_vl_proxy_cache_objects` | gauge | `tier` | `Low` | object count per cache tier (`l0`, `l1_memory`, `l2_disk`) |
| `loki_vl_proxy_cache_backend_fallthrough_total` | counter | none | `Low` | requests that missed every cache tier and fell through to the backend |
| `loki_vl_proxy_cache_restart_previous_flush_records` | gauge | `kind` | `Low` | records the previous graceful shutdown left in the response cache's restart hand-over (`-cache-shutdown-flush-timeout`), read from its manifest at start: `ranked` (disk records with their memory recency), `disk_write` (disk records the flush wrote because the disk lacked them), `memory` (memory-only answers); all 0 when the process started without a valid hand-over |
| `loki_vl_proxy_cache_restart_previous_flush_memory_bytes` | gauge | none | `Low` | memory-only answer bytes in that hand-over |
| `loki_vl_proxy_cache_restart_previous_flush_duration_seconds` | gauge | none | `Low` | how long that shutdown flush took |
| `loki_vl_proxy_cache_restart_previous_flush_complete` | gauge | none | `Low` | 1 when the process started from a valid hand-over whose flush finished inside its timeout, else 0 |
| `loki_vl_proxy_cache_restart_warm_entries` | gauge | `kind` | `Low` | entries the start-up warm-up (`-cache-startup-warm-bytes`) restored into the memory cache: `disk`, `memory`, and ranked entries it `skipped` (expired, a fresher live entry, over the budget, another build or configuration, unreadable, past the deadline) |
| `loki_vl_proxy_cache_restart_warm_bytes` | gauge | none | `Low` | bytes the start-up warm-up restored |
| `loki_vl_proxy_cache_restart_warm_duration_seconds` | gauge | none | `Low` | how long the start-up warm-up took; `/ready` answers 503 `response cache warming` meanwhile, at most `-cache-startup-warm-timeout` |
| `loki_vl_proxy_cache_restart_warm_done` | gauge | none | `Low` | 1 once the start-up warm-up finished or found no hand-over |
| `loki_vl_proxy_cache_restart_warm_planned_entries`, `..._planned_bytes` | gauge | `source` | `Low` | entries the warm-up found to restore and their bytes as stored (encoded disk bytes; a memory-only answer of the hand-over counts its decoded size), set before any value is read; `source` is `disk` (the restart hand-over) or `peer` (the [restore from peers](disk-cache.md#restore-from-peers) of a replica with nothing local to warm from: what the peers planned to send, in key and record bytes, growing as each stream starts). Every `loki_vl_proxy_cache_restart_warm_*` series with a `source` label has both |
| `loki_vl_proxy_cache_restart_warm_budget_bytes` | gauge | `source` | `Low` | most decoded bytes the warm-up may restore |
| `loki_vl_proxy_cache_restart_warm_processed_entries`, `..._processed_bytes` | gauge | `source` | `Low` | planned entries restored or skipped so far, and their stored bytes; updated after every batch (about 256 entries or 4 MiB) |
| `loki_vl_proxy_cache_restart_warm_restored_entries`, `..._restored_bytes` | gauge | `source` | `Low` | entries restored into the memory cache so far and their bytes there (key and decoded value), from the restart hand-over (`disk`) or from peers (`peer`); skipped entries are in neither; updated after every batch. A peer restore also queues restored values that are not memory-only to the local disk, which these do not count separately. For `source="disk"` they equal `..._warm_bytes` and `..._warm_entries` of kinds `disk` plus `memory`, so do not add the two together |
| `loki_vl_proxy_cache_restart_warm_skipped_entries` | gauge | `source`, `reason` | `Low` | planned entries not restored: `expired`, `superseded` (a fresher entry), `too_large` (over a tenth of `-cache-max-bytes`), `over_budget`, `memory_full` (`-cache-max` or `-cache-max-bytes`), `other_scope`, `unreadable`, `deadline`, `purged`, `clock_behind_flush` |
| `loki_vl_proxy_cache_restart_warm_throughput_bytes_per_second` | gauge | `source` | `Low` | decoded bytes restored per second: so far while it runs, over the whole warm-up after |
| `loki_vl_proxy_cache_restart_warm_remaining_seconds` | gauge | `source` | `Low` | estimated seconds left while the warm-up runs (elapsed x remaining share / done share); 0 otherwise |
| `loki_vl_proxy_cache_restart_warm_timeout_seconds` | gauge | `source` | `Low` | the time the warm-up was given (`-cache-startup-warm-timeout`) |
| `loki_vl_proxy_cache_restart_warm_outcome` | gauge | `source`, `outcome` | `Low` | 1 for `running`, or why the warm-up ended: `done`, `deadline`, `purged`, `clock_behind_flush`, `none` (no hand-over; for `peer`: no peer could send anything) |
| `loki_vl_proxy_cache_restart_index_rebuild_duration_seconds`, `..._index_rebuild_entries` | gauge | `source` | `Low` | how long the disk cache's index rebuild took at start, before the proxy listened, and the records it holds (`source="disk"` only) |
| `loki_vl_proxy_cache_startup_l1_requests`, `loki_vl_proxy_cache_startup_l1_hits` | gauge | none | `Low` | memory cache lookups and hits in the first 10 minutes after start, frozen after them: the start-up hit ratio with and without the warm-up |
| `loki_vl_proxy_cache_hit_ratio_since_start` | gauge | `tier`, `minutes` | `Low` | share of a response cache tier's lookups that hit between the start and `minutes` (`1`, `5`, `15`) after it, per `tier` (`l1_memory`, `l2_disk`, `l3_peer`): live until those minutes have passed, then frozen for the life of the process. The lookups are those of `loki_vl_proxy_cache_tier_requests_total` (reads of the whole tier stack; memory-only reads are not in it), so the disk ratio is over the lookups memory missed and the peer ratio over those memory and disk missed. A tier without lookups in a window has no series. Prometheus and OTLP |
| `loki_vl_proxy_translations_total` | counter | none | `Low` | successful LogQL to LogsQL translations |
| `loki_vl_proxy_translation_errors_total` | counter | none | `Low` | failed translations |
| `loki_vl_proxy_stats_memory_split_total` | counter | `parts`, `outcome` | `Low` | one recovery per refused stats read, by number of planned ranges (2–16) and outcome (`recovered` or `failed`). A failed read can stop before all parts run. Use `sum by (parts, outcome) (rate(loki_vl_proxy_stats_memory_split_total[5m]))` to account for replica restarts. |
| `loki_vl_proxy_internal_operation_total` | counter | `operation`, `outcome` | `Medium` | named internal operations including translation, parser preference, rewrites and upstream body completion; `operation="metadata_inventory_run_hours"` is the count by UTC hour that finds the changed buckets of a label listing's live run, outcome `ok`, `refused` (error status or open breaker), `unexpected` (not the hours of the run), `cancelled` or `error`; a rise in anything but `ok` means listings fall back to halving the run; the bucket merge of a bare range function over a parser counts each stage as `operation="bare_root_<stage>"`: `translate` (`ok`, `failed`), `series_limit` (the first-step count against the series limit: `over`, `proceed`, `failed`), `fields_probe` and `series_probe` (`proceed`, `too_large`, `stored_fields`, `raw_first`), `series_count` (one VictoriaLogs count: `tail` or `whole`, or the first count over the window's last 2,000 rows: `first_few` when it lets the window through, `first_many` when nearly every counted row is a series of its own, `first_open` when the tail count decides, `first_failed`), `stats_read` (`ok`, `failed`, `parts` for a window of 360 buckets or more, or of 60 buckets and 10,000 rows or more, read in time parts side by side, up to eight and no more than the `-stats-query-range-concurrency` slots free at the time), `chunks` (a window of more series than one read holds, read in time chunks: `read_N` with N the reads, 9 for nine or more, `series_limit` when the merged series pass the series limit, `failed`, `labels`), `merge` (`served`, `chunks`, `labels`), `ahead` (`started`: the window's stats read started beside its probes, because the selector's window of the same span passed them before, on this replica or, for a settled window, on any replica; `first_sight`: a window seen first started its stats read beside the series probe once its field probe let it through), `speculative_read` (the raw read started beside the probes of a request the time chunks do not answer, an instant query or a Logs Drilldown request, or after a refusal: `answer`, `error`, `stopped`) and `raw_chunks` (`quantile_over_time` or `rate_counter` whose raw read passed `-backend-max-buffered-response-bytes`, read in time chunks: `served`, `series_limit`, `error` for a chunk's own error answer, `too_large` when one step's window alone passes the bound and the raw read's answer stays); `operation="backend_retry_reason"` counts every repeated VictoriaLogs read by why it was repeated (`status_429`, `status_502`, `status_503`, `status_504`, `status_500` for a query_range window read, `deadline` for a window batch read again with fewer windows at once, `transport`); `operation="backend_call_abandoned"` counts VictoriaLogs reads the proxy stopped itself because it no longer needed the answer, by VictoriaLogs request type (today a label inventory row count past `-inventory-count-budget`), which are not upstream failures; `operation="metadata_inventory_count"` is `over_budget` (a count stopped at the budget) or `skipped_slow` (a count not started while its scope is slow, `-inventory-count-slow-for`); `operation="stream_label_names"` is `refresh`, `refresh_error`, `refresh_canceled` (stopped by shutdown, not a failure), `stale` or `cold_fallback`; `operation="stream_label_names_refresh_error"` counts each `refresh_error` once more by why it failed: `admission_queue_full` (the heavy-query or metadata-scan cap had no slot within its queue wait), `admission_wait` (the refresh's time ran out while it waited for a slot), `breaker_open`, `timeout` (the refresh's background timeout or the HTTP client's ran out during the VictoriaLogs call), `canceled`, `backend_status` (VictoriaLogs answered an error status), `transport` or `other`; the log line `stream label names refresh failed` carries the same `reason`; `operation="mixed_class_certificate"` is the field-name certificate of a grouped count or rate over `\| json` and `\| logfmt` on mixed lines: `certified_object_message` (an explicit `\| json k="[\"k\"]" \| logfmt` window whose native count holds the message to an object without `'`, `<`, `=`, `\` or a control character), `certified_ascii_message` (a window whose native count holds the message to printable ASCII: the bare order always, the explicit order where the window's message lengths do not fit the object form's envelope bound), `cache_hit`, `cache_hit_class` (a remembered window that does not certify) or `names_changed` (a field name appeared during the scan, so the full class answered) |
| `loki_vl_proxy_lowering_shadow_total` | counter | `result`, `construct` | `Low` | comparisons of the typed query-plan lowering with the string translator on live translation cache misses (opt-in, `-translate-shadow-sample`), and the queries the lowering translated instead of the translator (`-query-plan-lowering`, on by default): `result` is `match`, `mismatch`, `new_error`, `old_error`, `not_lowered`, `skipped`, `panic`, `budget`, `native_proxy_evaluated` (a ranking, `stddev` or `stdvar` the proxy evaluates itself whose lowering equals what the proxy runs: the operand's request and the levels applied to its answer), `known_divergence` (such a query whose plan holds a level the proxy's route drops, registry case `semantics/stddev-stdvar-nested-or-binary`: nothing compared) or `flipped` (a query translated by the lowering, nothing compared), and for the bare range function over a parser (`first_over_time`, `last_over_time`, `avg_over_time`, `stddev_over_time`, `stdvar_over_time`, `max_over_time`, `min_over_time` of an unwrapped label with no aggregation around it) `speculative_started`, `speculative_cancelled` and `speculative_used`: the raw read that starts beside the bucket merge's probes (at once for a window of 3 h and more, after the field listing for a window of 1,000 rows and more), stopped when the probes let the stats read through, and taken as the answer when the probes send the window to the raw evaluator or the read answers first (construct `RangeAgg root raw read`); `construct` is the node kind at the top of the plan (`LogSelect`, `RangeAgg`, `VectorAgg`, `Rank`, `BinOp`, `LabelReplace`, `VectorLit`, `Scalar`, `Opaque`), optionally followed by the part the lowering does not cover yet (or, for a root the proxy evaluates, `VectorAgg stddev` and `VectorAgg stdvar`; for the bucket merge of a bare range function, `RangeAgg root identity` for a request it served, `RangeAgg root chunks` for one it served from time chunks (its answer streamed past `-backend-max-buffered-response-bytes`), `RangeAgg raw chunks` for a `quantile_over_time` or `rate_counter` the raw evaluator served from time chunks, and why it left one to the raw evaluator: `RangeAgg root window`, `RangeAgg root plan`, `RangeAgg root exposure`, `RangeAgg root labels` (a stored field the series value cannot hold), `RangeAgg root size` (a stats answer above the body limit or slower than the raw read, from a count of the window's series), `RangeAgg root read` (the stats read failed), `RangeAgg root raw first` (the raw read answered first with an answer), and `RangeAgg root series limit` (a window over the series limit, given to the raw read at the merge's first step)), or `none` |
| `loki_vl_proxy_plan_defects_total` | counter | `endpoint`, `plan_route` | `Low` | requests the proxy validated as Loki does whose query VictoriaLogs refused (a proxy defect, answered with Loki's `500 Internal Server Error`), by client endpoint and the VictoriaLogs route of the refused call (`unknown` when the call was made outside the request); the `request error` line of each carries `plan_defect`, `plan_route`, `logsql_hash` (FNV-1a of the query sent) and VictoriaLogs' message as `upstream_error` |
| `loki_vl_proxy_limit_hits_total` | counter | `limit`, `outcome` | `Low` | requests that went over a bound of the limits registry, by the bound's flag without its dash and how the request was answered: `answered` (the bound's typed Loki answer; the `request error` line names `limit_flag` and `limit_value`) or `fallback` (a lower-memory strategy served it, such as the matched-only read of a binary operand over `-binary-metric-max-operand-samples`); both labels come from fixed sets |
| `loki_vl_proxy_query_complexity_rejections_total` | counter | `limit` | `Low` | requests refused for the size of their query or the time the proxy's own planning of it took, by the limit: `ast_nodes` (`-max-query-ast-nodes`), `nesting_depth` (`-max-query-nesting-depth`), `plan_time` (`-max-query-plan-time`); the request error log line carries `limit_flag` and `limit_value` |
| `loki_vl_proxy_internal_operation_duration_seconds` | histogram | `operation`, `outcome` | `Medium` | named-operation duration; backend_body_read includes HTTP and consumer time; `metadata_inventory_run_hours` is the latency of the count by hour |
| `loki_vl_proxy_request_phase_seconds` | histogram | `route`, `phase` | `Low` | time one client request spent per phase: `parse`, `translate`, `cache`, `vl`, `proxy` (the request's time minus `vl`, `cache` and `shared_wait`, so it includes `parse` and `translate`; an estimate when calls ran in parallel), `shared_wait` (the time the request waited for identical work in flight); a phase that did not run is not observed, `proxy` always is; Prometheus scrape only |
| `loki_vl_proxy_request_fanout` | histogram | `route`, `kind` | `Low` | work one client request caused, observed for every request, zero included: `parse`, `translate`, `cache_lookup`, `cache_hit`, `vl_call` counts; buckets 0, 1, 2, 3, 5, 8, 13, 21, 34, 55; Prometheus scrape only |
| `loki_vl_proxy_cache_reads_per_request` | histogram | `route`, `tier` | `Low` | cache tier reads one client request caused, per `tier` (`l1_memory`, `l2_disk`, `l3_peer`); what one read is: [Cache reads per request](#cache-reads-per-request). Observed for every request, zero included; a route has series once one of its requests has read a cache. Buckets as `request_fanout`. Prometheus and OTLP (OTLP names the route attribute `http.route`, as for the other route metrics) |
| `loki_vl_proxy_cache_lookup_seconds` | histogram | `tier`, `result` | `Low` | time of one cache lookup by the tier that answered (`l1_memory`, `l2_disk`, `l3_peer`, `none` for a miss of the full stack) and `result` (`hit`, `miss`, `stale`); buckets from 10 microseconds; Prometheus scrape only |
| `loki_vl_proxy_backend_read_bytes_total` | counter | `kind` | `Low` | consumed decoded VL HTTP body bytes recorded at close; fixed `raw`, `stats`, `metadata`, `other` kinds; not encoded network traffic or cache bytes; both Prometheus and OTLP |
| `loki_vl_proxy_backend_inflight_body_bytes` | gauge | none | `Low` | decoded bytes read so far from VictoriaLogs response bodies not closed yet; a body's bytes leave it when the body closes (what a caller decoded may live on); Prometheus and OTLP |
| `loki_vl_proxy_backend_inflight_body_bytes_max` | gauge | none | `Low` | highest `backend_inflight_body_bytes` since the process started; Prometheus and OTLP |
| `loki_vl_proxy_backend_heavy_queue_wait_seconds` | histogram | `outcome` (`admitted`, `rejected`, `canceled`, `skipped`, `failed_fast`: every slot busy and the client's deadline before its queue wait, answered Loki's timeout at once) | `Low` | time a heavy VictoriaLogs call waited for a `-backend-max-concurrent-heavy-queries` slot; `rejected` is the 429 after `-backend-heavy-query-queue-wait`, `skipped` a background refresh that does not wait; buckets 0.5 ms to 30 s; Prometheus and OTLP |
| `loki_vl_proxy_backend_heavy_slots_in_use`, `loki_vl_proxy_backend_heavy_queued` | gauge | none | `Low` | heavy calls holding a slot, and waiting for one, at scrape time; exported only with `-backend-max-concurrent-heavy-queries` above 0; Prometheus and OTLP |
| `loki_vl_proxy_patterns_forward_failures_total` | counter | `reason` (`timeout`, `canceled`, `status`, `too_large`, `error`) | `Low` | `/patterns` forwards to the peer holding the selector's pattern state that failed (the request then falls back locally): no answer in time, the client went away, a status other than 200, an answer over the forward's read bound, any other failure; Prometheus and OTLP |
| `loki_vl_proxy_fleet_flight_requests_total` | counter | `role` (`leader`, `joiner_remote`, `joiner_local`) | `Low` | requests by their part in a fleet single flight (`-fleet-flight`): `leader` (on the key's owner, a peer's request that ran the VictoriaLogs call for the fleet), `joiner_remote` (on the owner, a peer's request answered with no call of its own: it joined the owner's flight or read its cache), `joiner_local` (on the asking replica, a request that waited for the answer its replica read from the owner); Prometheus and OTLP |
| `loki_vl_proxy_fleet_flight_fallbacks_total` | counter | `reason` (`owner_down`, `owner_timeout`, `owner_busy`, `owner_lost`, `unshared`, `key_mismatch`, `too_large`, `refused`) | `Low` | requests a replica answered with its own VictoriaLogs call after asking the key's owner, by why the owner did not answer; `refused` is an owner that answered 401 or 403 (another peer token, or this replica's address is not in its peer set: a settings difference); `unshared` is an owner without an answer a local follower would get (its own cancellation, timeout or queue, a failure another request handed it, a success its response cache does not keep); a failure the owner's error layer recorded in a shared class is relayed, not a fallback and `key_mismatch` an owner of another build, configuration or VictoriaLogs release |
| `loki_vl_proxy_fleet_flight_owner_wait_seconds` | histogram | none | `Low` | time a request waited for the answer of its key's owner, for the answers it used: the owner's VictoriaLogs call, or less when it joined a call in progress or read its cache |
| `loki_vl_proxy_coalesced_total` | counter | none | `Low` | requests served from coalesced results |
| `loki_vl_proxy_coalesced_saved_total` | counter | none | `Low` | backend requests saved by coalescing: callers that got a shared call's answer (or its failure) without running it; a caller that starts the call again after an inherited cancellation is not counted |
| `loki_vl_proxy_served_request_duration_seconds` | histogram | `route`, `served` | `Low` | client request latency by how the request was served; see [VictoriaLogs savings and speedup](#victorialogs-savings-and-speedup); Prometheus scrape (OTLP pushes its count as `loki_vl_proxy_served_requests_total`) |
| `loki_vl_proxy_served_response_bytes_total`, `loki_vl_proxy_served_vl_calls_total`, `loki_vl_proxy_served_vl_seconds_total`, `loki_vl_proxy_served_vl_bytes_total`, `loki_vl_proxy_served_vl_rows_total` | counter | `route`, `served` | `Low` | bytes written to clients and the VictoriaLogs calls, time, decoded bytes and raw-query rows those requests made themselves, by how they were served; Prometheus and OTLP |
| `loki_vl_proxy_vl_reuse_total` | counter | `route`, `layer`, `tier`, `cost` | `Low` | answers client requests reused instead of asking VictoriaLogs, counted once at the tier that answered; `cost` is `recorded` or `unknown`; Prometheus and OTLP |
| `loki_vl_proxy_vl_avoided_calls_total`, `loki_vl_proxy_vl_avoided_seconds_total`, `loki_vl_proxy_vl_avoided_bytes_total`, `loki_vl_proxy_vl_avoided_rows_total` | counter | `route`, `layer`, `tier` | `Low` | the VictoriaLogs work measured when each reused answer with a recorded cost was built; Prometheus and OTLP |
| `loki_vl_proxy_response_tuple_mode_total` | counter | `mode` | `Low` | emitted log tuple contract mode by client behavior (Prometheus scrape only today) |
| `loki_vl_proxy_uptime_seconds` | gauge | none | `Low` | process uptime |
| `loki_vl_proxy_active_requests` | gauge | none | `Low` | current in-flight requests |
| `loki_vl_proxy_circuit_breaker_state` | gauge | none | `Low` | `0=closed`, `1=open`, `2=half-open` |
| `loki_vl_proxy_http_connections` | gauge | `state` | `Low` | current downstream HTTP server connections by state |
| `loki_vl_proxy_http_connection_transitions_total` | counter | `state` | `Low` | downstream HTTP server connection state transitions |
| `loki_vl_proxy_http_connection_rotations_total` | counter | `reason` | `Low` | downstream HTTP/1.x connection rotations triggered by the proxy |
| `loki_vl_proxy_auth_failures_total` | counter | `reason` (`missing`, `malformed`, `invalid`, `tenant_denied`, `busy`) | `Low` | requests refused by caller authentication (`-server.auth-users-file`); exported only with it on. `invalid` counts unknown users, wrong passwords and unknown tokens alike; `busy` counts `429` answers when every bcrypt slot (`-server.auth-max-concurrent-verifications`) stayed taken |
| `loki_vl_proxy_auth_users_reload_failures_total` | counter | — | `Low` | users file reloads that failed and kept the last good users (the log line says why); exported only with caller authentication on |
| `loki_vl_proxy_parser_metric_evaluations_total` | counter | `evaluator`, `reason` | `Low` | metric queries over a `\| json` or `\| logfmt` pipeline by the evaluator that answered them (`vl_stats_buckets`: VictoriaLogs stats over unpacked fields, no raw rows; `raw_rows`: the exact row evaluator, bounded by `-manual-range-metric-row-limit`) and why: `pushdown`; `probe` (a `\| limit 1` probe found a line the two parsers read differently, so the line shapes of that stream are worth a look); `ineligible` (a pipeline the pushdown does not cover: `keep`, a second parser, an `_extracted` or `__error__` label, a filter accepting the empty value without `drop __error__`); `grid` (no bucket grid for the step and range) |
| `loki_vl_proxy_step_adjusted_total` | counter | `endpoint`, `mode` (`adaptive`, `floor`), `reason` | `Low` | range metric answers given at a raised step (`-range-metric-step-mode`); `reason` is the flag of the read bound the requested step passed (`backend-max-buffered-response-bytes`, `manual-range-metric-row-limit`, `ordered-json-metric-max-bytes`, `ordered-json-metric-max-samples`, `binary-metric-max-operand-bytes`, `multi-tenant-max-merged-response-bytes`), or `range-metric-min-step` for the floor. Each adjusted answer also writes a `query step adjusted` log line (requested_step, effective_step, factor, reason, estimate_source: retry, learned or floor) |
| `loki_vl_proxy_step_adjust_factor` | histogram | `endpoint` | `Low` | effective step divided by the requested step of the adjusted answers (buckets 2 to 1024) |
| `loki_vl_proxy_slow_requests_total` | counter | `system`, `route` | `Low` | requests at or over their slow threshold: `system="loki"` a client request over `-slow-query-threshold`, `system="vl"` one VictoriaLogs call over `-slow-upstream-threshold` (see Slow Queries) |

`tier="l0"` is the hot-key index that sits alongside the lookup tiers, not a lookup tier itself: `requests` counts every cache request that touched it, `hits` counts requests whose key was already hot, `misses` counts first observations of a key, and `cache_objects{tier="l0"}` is the current bounded index population.

Operational notes for these hot paths:

- `query_range` and `labels` benchmarks in CI track both cache-hit and cache-bypass behavior
- multi-tenant read fanout and merged response bodies are capped to keep a single request from exhausting proxy memory
- synthetic tail keeps bounded dedup state so long-running websocket sessions do not grow without limit

### Semantic cache layers

For production Drilldown investigations, see the
[cache troubleshooting guide](cache-troubleshooting.md), including settled-step
eligibility/admission reasons and structured debug decision logs.

Prometheus scrape and OTLP push expose the same `loki_vl_proxy_cache_layer_*`
families. `layer` is `loki`, `vl` or `unknown`; `component` is `primary`,
`compat`, `translation` or `field_names`. These are fixed labels, without
tenant, credential, query or cache-key values. Layers describe payload
semantics; tiers describe where a lookup runs.

| Suffix after `loki_vl_proxy_cache_layer_` | Type | Meaning |
|---|---|---|
| `requests_total`, `hits_total`, `misses_total`, `stale_hits_total` | counter | Tier lookup outcomes; hits return a candidate which a caller may still reject during semantic validation |
| `read_bytes_total` | counter | Decoded value bytes returned by tier lookups |
| `write_bytes_total`, `admissions_total`, `rejections_total` | counter | L1 admission or L2 queue admission; replacements are new accepted writes |
| `evictions_total` | counter | Actual L1 entries or committed L2 records removed by capacity/expiry; excludes explicit invalidation, replacements and rejected incoming values |
| `objects`, `bytes` | gauge | L1 resident entries and key/value bytes; L2 committed records and key/encoded-record bytes |
| `lookup_seconds_total` | counter | Elapsed logical L2/L3 lookup time, including misses; not isolated mutex wait time |
| `disk_index_bytes`, `disk_queue_bytes` | gauge | Accounted RAM for the L2 index and pending-plus-flushing writes |
| `disk_encoded_read_bytes_total`, `disk_encoded_write_bytes_total` | counter | Encoded records copied from bbolt or written in successful transactions, excluding key and filesystem overhead |
| `coalesced_total`, `coalesced_saved_total`, `coalesced_wait_total`, `coalesced_wait_seconds_total` | counter | Successful shared requests, actual saved backend calls, follower waits and cumulative wait time; labels contain `layer` only |

Tier-labelled series use `l1_memory`, `l2_disk` and `l3_peer`. L3 exports
lookup outcomes, decoded reads and lookup duration. Peer occupancy and
write/admission/eviction series are omitted because these snapshots do not
measure them. L1 lookup time is also omitted. L2 can return a pending/flushing
RAM value: an L2 hit or decoded read is not proof of an SSD read. Encoded
record traffic is application traffic, not physical device throughput or IOPS.
Value-byte counters refer to the bytes passed to/from the cache after any
storage-codec decoding. A typed binary payload or an HTTP-compressed response
still counts its own representation; these counters do not decode application
payloads or estimate uncompressed log volume.
Encoded write bytes count record `Put` operations in successful transactions,
including records removed later in the same batch; they are not net retained
growth. Deletes, page writes, journal/filesystem amplification and failed
transactions are not estimated by that counter.

The mixed primary store attributes audited namespaces explicitly: Loki
responses, resolved log windows and `query-steps:v1:` are `loki`;
`stats-extent:v1:`, `vlinv-v1:` and backend field-name results are `vl`.
Unrecognized or ambiguous families remain `unknown`. Translation and
field-name auxiliary caches have fixed instance attribution because their
keys need not identify a semantic family. Compatibility responses are the
`compat` component, separate from the legacy `l0` hotness index. Distinct
cache instances are counted once even when profile/configuration pointers
alias; an aliased L2 store is attributed to its first component only.

RAM/index/queue bytes are application accounting charges. They exclude cache
object/map overhead, bbolt engine state, codec scratch and general in-flight
work; queue and L1 charges may reference shared payload backing memory.
They cannot be summed into measured unique heap or RSS. L2 logical bytes do
not divide the shared database file between layers; the legacy
`cache_bytes{tier="l2_disk"}` remains whole-file length. LRU eviction does not
necessarily shrink that file. Gauges include expired entries until removal,
and counters may advance during a scrape.

Backend coalescer observations belong to `vl`: its integrated call sites
wrap VL HTTP calls. `coalesced_total` retains the existing successful-shared
request definition, which includes a shared leader. `coalesced_saved_total`
and waits count actual followers, including shared failures. Disabled or
guard-rejected calls do not invent saved work. These are not peer transport
coalescer or resident cache statistics.

Examples:

```promql
# Accounted resident key/value bytes by semantic layer.
sum by (layer) (loki_vl_proxy_cache_layer_bytes{tier="l1_memory"})
# Decoded cache delivery bytes/second, not SSD/network bandwidth.
sum by (layer, tier) (rate(loki_vl_proxy_cache_layer_read_bytes_total[5m]))
# Committed encoded record traffic/second and actual expiry/capacity removals.
sum by (layer) (rate(loki_vl_proxy_cache_layer_disk_encoded_write_bytes_total[5m]))
sum by (layer, tier) (rate(loki_vl_proxy_cache_layer_evictions_total[5m]))
```

### Why entries leave or never enter

These families break the layer counters down by cause. They carry `layer`
(`loki`, `vl`, `unknown`) and `tier` (`l1_memory`, `l2_disk`) plus `reason`,
summed over the cache components, with no tenant, query or key values: a
fixed set of about 480 series per replica. They are read from atomics without
the cache's locks, in both Prometheus scrape and OTLP push. How to act on them
is in the [sizing guide](cache-troubleshooting.md#size-the-cache-from-its-eviction-signals).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `loki_vl_proxy_cache_evictions_total` | counter | `layer`, `tier`, `reason` | entries that left a tier; `expired` + `capacity` equals `loki_vl_proxy_cache_layer_evictions_total` summed over components (between L2 flushes: a scrape taken while one commits can see its layer count before its reasons) |
| `loki_vl_proxy_cache_admission_rejections_total` | counter | `layer`, `tier`, `reason` | values a tier did not store; every reason but `memory_only` and `not_replica` sums to `loki_vl_proxy_cache_layer_rejections_total` |
| `loki_vl_proxy_cache_entry_age_at_eviction_seconds` | histogram | `layer`, `tier`, `reason` (`expired`, `capacity`) | time since the value entered the tier on this replica; buckets 1s to 24h |
| `loki_vl_proxy_cache_entry_hits_at_eviction` | histogram | `layer`, `tier`, `reason` (`expired`, `capacity`) | lookups the entry answered from that tier; buckets 0 to 100 |
| `loki_vl_proxy_cache_promotions_total` | counter | `layer`, `from`, `to` | lower-tier hits copied up: `l2_disk` or `l3_peer` to `l1_memory`, and `l3_peer` hits handed to the local `l2_disk` queue |
| `loki_vl_proxy_cache_demotions_total` | counter | `layer`, `from` (`l1_memory`), `to` (`l2_disk`), `result` | L1 capacity evictions of entries read at least once handed to L2 by `-cache-demote-on-evict`: `retained` (L2 held a current copy and keeps it newest in its recency order) or `written` (L2 held none and queued the value with the TTL it had left); always 0 with the flag off |
| `loki_vl_proxy_cache_l2_read_seconds` | histogram | `layer` | one L2 lookup that read a record from bbolt: the index lock, the read and the decode; hits from the pending write queue are not reads; buckets 50µs to 500ms |
| `loki_vl_proxy_cache_l2_read_bytes` | histogram | `layer` | encoded bytes of one L2 record read; buckets 256 B to 16 MiB |
| `loki_vl_proxy_cache_ttl_seconds` | gauge | `class` | base TTL each answer class is stored with (table below) |

Sizing signals, with `-cache-sizing-signals` (off by default; the primary cache only):

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `loki_vl_proxy_cache_ghost_hits_total` | counter | `tier` (`l1_memory`, `l2_disk`), `scenario` (`2x_bytes`, `2x_ttl`) | estimated misses of the tier that twice its entry and byte budgets, or every TTL doubled, would have answered (a ghost cache of keys only; never served) |
| `loki_vl_proxy_cache_working_set_keys`, `loki_vl_proxy_cache_working_set_bytes` | gauge | `window` (`5m`, `1h`, `24h`) | estimated distinct memory-cache keys looked up or stored in the window, and their answer and key bytes |
| `loki_vl_proxy_cache_reuse_interval_seconds` | histogram | `layer` | time between two request-level lookups of one key (hit or miss), from the sample (not scaled) |
| `loki_vl_proxy_cache_hit_bytes_total` | counter | `class`, `tier` (`l1_memory`, `l2_disk`, `l3_peer`) | answer bytes request-level lookups got from each tier |
| `loki_vl_proxy_cache_requested_bytes_total` | counter | `class` | answer bytes asked for: the hit bytes plus the bytes stored in memory after a full miss |
| `loki_vl_proxy_cache_sizing_dropped_events_total` | counter | `tier` | sampled events a full buffer dropped; while above 0 the sampled figures are a lower bound |
| `loki_vl_proxy_cache_miss_causes_total` | counter | `class`, `cause` | estimated request-level lookups no tier answered, by why: `first_seen` (not looked up or stored on this replica in the last 24h), `expired` (stored here, its TTL ran out), `evicted` (stored here, gone before its TTL ran out), `not_replica` (looked up here before, never stored here, and this replica is not one of the key's peer-cache replicas), `not_stored` (looked up here before, no answer stored here); and `bypassed`: an answer the cache held that a near-now request fetched again (the lookup itself counted as a hit) |

`class` is the answer class from the key's namespace: `query_range` (also the
settled steps and windows), `query`, `series`, `labels` (label names, values
and inventories), `volume` (also `index_stats`), `detected`, `patterns`,
`other`. The ghosts, the working set and the reuse intervals follow a
1-in-16 hash sample of the keys, scaled by 16 (the reuse histogram counts
sampled lookups); lookups reach them through a lossy buffer, so under bursts
they are a lower bound. Request-level lookups are the full-stack ones
(`GetWithTier`, `GetSharedWithAge`) the cache tier requests count. The miss
causes read what this replica saw of a sampled key (at most 16384 sampled
keys over 24h, so past that bound older keys read as `first_seen`). The series
set is fixed: 134 series.

| `reason` | Tier | Cause |
|---|---|---|
| `expired` | eviction, L1 and L2 | the TTL ran out (the cleanup sweep, the expiry sweep before a capacity eviction, an L2 expiry delete or the start-up scan) |
| `capacity` | eviction, L1 and L2 | least recently used when a new entry needed room: `-cache-max`, `-cache-max-bytes`, the non-owner shadow tenth, `-disk-cache-max-entries`, `-disk-cache-max-bytes`, `-disk-cache-max-index-bytes` |
| `replaced` | eviction, L1 and L2 | a newer value for the same key took its place |
| `invalidated` | eviction, L1 and L2 | L1: an explicit invalidation; L2: a record whose newer write could not be stored, or that could not be read back |
| `flush` | eviction, L1 and L2 | a purge of the tier |
| `single_entry_budget` | rejection, L1 | value above a tenth of `-cache-max-bytes` |
| `source_expired` | rejection, L1 | a peer or disk copy whose source deadline passed before it was stored |
| `shadow_budget` | rejection, L1 | no room in the non-owner shadow tenth |
| `too_large` | rejection, L2 | value above the L2 entry limit (a tenth of `-cache-max-bytes`) or `-disk-cache-max-bytes` |
| `queue_full` | rejection, L2 | no room in `-disk-cache-max-buffer-bytes` |
| `ttl_below_minimum` | rejection, L2 | TTL under `-disk-cache-min-ttl` |
| `capacity` | rejection, L2 | a queued write that lost to entries used after it was queued when the flush did not fit |
| `invalid_key`, `encode_failed`, `closed` | rejection, L2 | an empty or over-long key, a record that could not be encoded, a write after shutdown began |
| `memory_only`, `not_replica` | L2 placement skip | a memory-only answer (including patterns entries), a non-owner shadow copy; not refused writes |

The age and hits histograms observe expiry and capacity evictions only. L1
counts a hit when its deferred LRU promotion is applied; the promotion buffer
drops under bursts and `Peek` does not promote, so L1 hits are a lower bound.
An L2 record found by the start-up scan has no known admission time and is
counted by reason without an age, as is an L1 entry the restart warm-up
admitted. Demotions happen only with `-cache-demote-on-evict` (off by
default): L1 and L2 copies are otherwise written together, so an L1 eviction
leaves the L2 copy where it was.

| `class` | Cache | TTL |
|---|---|---|
| `query_range`, `query` | Loki answer cache | 5m, or shorter with `-cache-answer-ttl-query-range` / `-cache-answer-ttl-query` |
| `labels`, `label_values`, `series`, `detected_fields`, `detected_field_values`, `detected_labels`, `index_stats`, `volume`, `volume_range` | Loki answer cache | per endpoint (5m, 5m, 30s, 90s, 90s, 90s, 10s, 10s, 10s), or shorter with `-cache-answer-ttl-<class>` (class with dashes) |
| `query_range_settled`, `query_settled`, `labels_settled`, `label_values_settled`, `series_settled`, `detected_fields_settled`, `detected_field_values_settled`, `detected_labels_settled`, `index_stats_settled`, `volume_settled`, `volume_range_settled` | Loki answer cache (and the read cache of the detected, index stats and volume classes) for requests over settled windows | `-cache-answer-settled-ttl-<class>`. A row appears only while its class has a settled TTL longer than its near-now TTL |
| `patterns` | Loki answer cache | kept until replaced (about 100 years) |
| `labels_handler`, `label_values_handler` | label list and value caches | `-labels-cache-ttl` (5m when 0) |
| `label_inventory` | label inventory | 5m fixed |
| `metadata_negative` | empty label lists | max(30s, `-disk-cache-min-ttl`, `-peer-write-through-min-ttl`) |
| `query_range_window_recent`, `query_range_window_history` | split `query_range` windows | `-query-range-recent-cache-ttl` (windows within `-query-range-freshness`), `-query-range-history-cache-ttl` |
| `query_range_extent` | settled buckets and steps | `-query-range-extent-cache-ttl` |
| `parse_risk_probe` | parse-risk and level-presence verdicts | `-parse-risk-probe-cache-ttl` |

The label list, label value, detected field and detected label handler caches
scale their base TTL with the request window: x3 up to 6h, x10 up to 24h, x20
up to 7d, never above 1h, and 1h beyond 7d. The Loki answer cache keeps the
unscaled TTL. A `-cache-answer-ttl-<class>` setting shortens the class's base
TTL (the gauge shows it); the detected field and label handler caches scale
the shortened base.

### Settled answers

These signals show the settled answer TTLs (`-cache-answer-settled-ttl-<class>`, [Keeping settled answers longer](configuration.md#keeping-settled-answers-longer)):

| Signal | What it shows |
|---|---|
| `loki_vl_proxy_cache_settled_answers_total{endpoint,result}` | the requests of each class with a settled TTL, by what the Loki answer cache did: `hit` (a settled request answered from the cache), `miss_settled` (a settled request the cache could not answer), `not_settled` (a near-now request, or one of a tenant in the delete quiet period) |
| `loki_vl_proxy_cache_ttl_seconds{class="<class>_settled"}` | the settled TTL of each class that has one (no row: the class keeps its near-now TTL) |
| `loki_vl_proxy_request_time_shape_total{endpoint,end="settled"}` | requests that end more than `-query-range-freshness` before now: an upper bound of the requests a settled TTL can serve (labels, label values and series settle only after `-max-metadata-cache-freshness`) |
| `loki_vl_proxy_cache_hit_bytes_total{class,tier}` / `loki_vl_proxy_cache_requested_bytes_total{class}` | the byte hit ratio of each class, with `-cache-sizing-signals`. Compare it before and after a change |
| `cache.result` on the `request` log line | whether one request was a hit. The line does not carry the request's window, so it does not show whether the window was settled |

`loki_vl_proxy_cache_settled_answers_total` is counted once per request, at the first lookup of the Loki answer cache, and only for a class with a settled TTL: a proxy without the setting exports nothing and does no extra work. `endpoint` is one of the eleven answer classes and `result` one of `hit`, `miss_settled` and `not_settled`, so the family has at most 33 series. A series appears when it is first counted. A settled request that joins an identical request in flight counts as `miss_settled`. The counter describes the Loki answer cache only: a settled miss there can still be answered by the read cache of the detected, index stats and volume classes without a VictoriaLogs call. Prometheus and OTLP carry the same name, labels and help text.

```promql
# Share of the requests of each class with a settled TTL that were settled.
sum by (endpoint) (rate(loki_vl_proxy_cache_settled_answers_total{result=~"hit|miss_settled"}[1h]))
  / sum by (endpoint) (rate(loki_vl_proxy_cache_settled_answers_total[1h]))
# Hit ratio of the settled requests (the Loki answer cache).
sum by (endpoint) (rate(loki_vl_proxy_cache_settled_answers_total{result="hit"}[1h]))
  / sum by (endpoint) (rate(loki_vl_proxy_cache_settled_answers_total{result=~"hit|miss_settled"}[1h]))
```

### Query-Range Windowing Metrics

These are the primary signals for long-range query performance and backend protection:

| Metric | Type | Labels | Cardinality | Description |
|---|---|---|---|---|
| `loki_vl_proxy_window_cache_hit_total` | counter | none | `Low` | cached split windows served without backend scan |
| `loki_vl_proxy_window_cache_miss_total` | counter | none | `Low` | split windows requiring backend scan |
| `loki_vl_proxy_window_fetch_seconds` | histogram | none | `Low` | backend fetch duration per split window |
| `loki_vl_proxy_window_merge_seconds` | histogram | none | `Low` | merge duration for split-window responses |
| `loki_vl_proxy_window_count` | histogram | none | `Low` | split windows per `query_range` request |
| `loki_vl_proxy_window_prefilter_attempt_total` | counter | none | `Low` | prefilter runs against `/select/logsql/hits` |
| `loki_vl_proxy_window_prefilter_error_total` | counter | none | `Low` | prefilter failures (proxy safely falls back to full window fanout) |
| `loki_vl_proxy_window_prefilter_kept_total` | counter | none | `Low` | split windows retained for real log fanout |
| `loki_vl_proxy_window_prefilter_skipped_total` | counter | none | `Low` | split windows skipped as empty by prefilter |
| `loki_vl_proxy_window_prefilter_hit_ratio` | gauge | none | `Low` | current prefilter kept/total ratio (0-1) |
| `loki_vl_proxy_window_span_read_total` | counter | none | `Low` | VictoriaLogs reads covering several uncached windows of a sparse log query (`-query-range-span-max`) |
| `loki_vl_proxy_window_span_complete_total` | counter | none | `Low` | windows a span read answered in full and kept in the window cache |
| `loki_vl_proxy_window_span_unproven_total` | counter | none | `Low` | windows past the row where a span reached its limit (the window holding that row is read on its own next) |
| `loki_vl_proxy_window_retry_total` | counter | none | `Low` | per-window retry attempts after retryable backend failures |
| `loki_vl_proxy_window_degraded_batch_total` | counter | none | `Low` | batches that were downgraded to lower parallelism |
| `loki_vl_proxy_window_partial_response_total` | counter | none | `Low` | partial query-range responses returned when slow windows exceed budget |
| `loki_vl_proxy_window_prefilter_duration_seconds` | histogram | none | `Low` | prefilter latency |
| `loki_vl_proxy_window_adaptive_parallel_current` | gauge | none | `Low` | current adaptive split-window parallelism |
| `loki_vl_proxy_window_adaptive_latency_ewma_seconds` | gauge | none | `Low` | adaptive EWMA latency |
| `loki_vl_proxy_window_adaptive_error_ewma` | gauge | none | `Low` | adaptive EWMA backend error ratio |

### Numeric label filter conversion check

A number or size label filter after one `| json` or `| logfmt` parser (`| json | status >= 500`) answers as Loki does
for a value Loki fails to convert: VictoriaLogs marks those rows in the query's own read, and a metric query looks up
the marked rows to answer Loki's 400. Beside the read, a metric query over a window of at least four minutes probes the
newest slice of its window (a sixty-fourth, between 15 seconds and one minute) for such a row, so a query Loki fails at
once answers the 400 without waiting for the whole read; a probe that found nothing is not sent again for a minute for
the same tenant scope and text (the `-numeric-filter-probe-*` flags). A duration comparison keeps the unmarked text. Its work is in `loki_vl_proxy_internal_operation_total` and
`loki_vl_proxy_internal_operation_duration_seconds` with `operation="numeric_filter_conversion_check"`:

| `outcome` | Counted when | Duration |
|---|---|---|
| `read_marked` | a VictoriaLogs read of such a query marks the rows Loki fails to convert | none |
| `read_unmarked` | a read of such a query does not mark them: its query text would pass the lowering's 8 KiB budget (VictoriaLogs refuses queries longer than `-search.maxQueryLen`), or the read is not written by the query plan; Loki's error is not answered for it | none |
| `lookup_error` | the lookup found a marked row holding a value Loki fails to convert: the request answers Loki's 400 | the lookup |
| `lookup_converted` | every marked row the lookup read holds a value Loki converts: the answer stands | the lookup |
| `lookup_unconfirmed` | the lookup could not decide (VictoriaLogs failed, or the rows were gone): the request answers Loki's failed-backend 500 | the lookup |
| `slice_error` | the first-slice probe found a line Loki fails to convert: the request answers Loki's 400 and stops its read | the probe |
| `slice_clean` | the first-slice probe found none: the read decides | the probe |
| `slice_skipped` | the same probe found none in the last minute, or runs for another request now: the read decides without it | none |

A rising `read_unmarked` share shows queries answered without Loki's conversion errors; `lookup_unconfirmed` should
stay near zero.

The marked range read of such a metric (`stats_query_range`) unpacks only the fields its pipes read:
`| unpack_json fields (method, status, ...) keep_original_fields` in place of `| unpack_json`, which writes every key of
every line. The proxy builds this read from the query plan's typed tree, never from the outgoing text, and only where
the route that sends the read builds its stats from typed parts: a step equal to the range, and the bucket read of a
count over a step shorter or longer than the range. Every other read keeps the whole unpack: an instant query, a
binary operation of two filtered operands, a `bytes_over_time` or `bytes_rate` bucket read (it reads `_msg`), a read of
`_time`, `_stream` or a wildcard, a field name that is not letters, digits and underscores (a label with an underscore
is also read from its hyphen spelling, so it keeps the whole unpack), or a pipe the analysis has no rule for. The lookup of the rows a projected read marks reads the same projected unpack, so a line with a `_time` key is found at its own time; the first-slice probe and the raw-row routes read the whole unpack.
`loki_vl_proxy_internal_operation_total` with `operation="stats_unpack_projection"` counts the marked range reads:

| `outcome` | Counted when |
|---|---|
| `projected` | the read was sent with the projected unpack |
| `whole` | the read was sent with the whole unpack |

### Patterns Snapshot Metrics

These metrics track the proxy-side pattern cache and snapshot lifecycle.

| Metric | Type | Labels | Cardinality | Description |
|---|---|---|---|---|
| `loki_vl_proxy_patterns_detected_total` | counter | none | `Low` | unique patterns detected from pattern mining |
| `loki_vl_proxy_patterns_stored_total` | counter | none | `Low` | pattern entries stored in proxy cache or snapshot updates |
| `loki_vl_proxy_patterns_restored_from_disk_total` | counter | none | `Low` | pattern entries restored from on-disk snapshots |
| `loki_vl_proxy_patterns_restored_from_peers_total` | counter | none | `Low` | pattern entries restored from peer snapshots |
| `loki_vl_proxy_patterns_restored_disk_entries_total` | counter | none | `Low` | snapshot cache keys restored from disk |
| `loki_vl_proxy_patterns_restored_peer_entries_total` | counter | none | `Low` | snapshot cache keys restored from peers |
| `loki_vl_proxy_patterns_deduplicated_total` | counter | `source` | `Low` | duplicate pattern snapshot entries removed by source (`mem`, `disk`, `peer`) |
| `loki_vl_proxy_patterns_in_memory` | gauge | none | `Low` | current number of patterns held in in-memory snapshot state |
| `loki_vl_proxy_patterns_cache_keys` | gauge | none | `Low` | current number of pattern cache keys held in memory |
| `loki_vl_proxy_patterns_in_memory_bytes` | gauge | none | `Low` | current bytes used by in-memory pattern snapshot payloads |
| `loki_vl_proxy_patterns_last_response_patterns` | gauge | none | `Low` | pattern entries returned in the most recent `/patterns` response |
| `loki_vl_proxy_patterns_last_response_bytes` | gauge | none | `Low` | encoded size of the most recent `/patterns` response |
| `loki_vl_proxy_patterns_persisted_disk_entries` | gauge | none | `Low` | snapshot cache keys present in the last persisted disk snapshot |
| `loki_vl_proxy_patterns_persisted_disk_patterns` | gauge | none | `Low` | pattern entries present in the last persisted disk snapshot |
| `loki_vl_proxy_patterns_persisted_disk_bytes` | gauge | none | `Low` | last persisted pattern snapshot size on disk |
| `loki_vl_proxy_patterns_persist_writes_total` | counter | none | `Low` | completed pattern snapshot writes to disk |
| `loki_vl_proxy_patterns_persist_write_bytes_total` | counter | none | `Low` | cumulative bytes written by pattern snapshot persistence |
| `loki_vl_proxy_patterns_restored_disk_bytes_total` | counter | none | `Low` | cumulative bytes restored from on-disk pattern snapshots |
| `loki_vl_proxy_patterns_restored_peer_bytes_total` | counter | none | `Low` | cumulative bytes restored from peer snapshot warmup |
| `loki_vl_proxy_patterns_source_lines_requested_total` | counter | none | `Low` | source lines requested from backend pattern fetches |
| `loki_vl_proxy_patterns_source_lines_scanned_total` | counter | none | `Low` | source lines scanned from backend responses |
| `loki_vl_proxy_patterns_source_lines_observed_total` | counter | none | `Low` | source lines accepted into the pattern miner |
| `loki_vl_proxy_patterns_windows_attempted_total` | counter | none | `Low` | pattern fetch windows attempted |
| `loki_vl_proxy_patterns_windows_accepted_total` | counter | none | `Low` | pattern fetch windows accepted into the merged response |
| `loki_vl_proxy_patterns_windows_capped_total` | counter | none | `Low` | pattern fetch windows that hit the per-window source line cap |
| `loki_vl_proxy_patterns_second_pass_windows_total` | counter | none | `Low` | pattern fetch windows retried with a higher line limit |
| `loki_vl_proxy_patterns_mined_pre_merge_total` | counter | none | `Low` | pattern entries mined before cross-window merge |
| `loki_vl_proxy_patterns_mined_post_merge_total` | counter | none | `Low` | pattern entries after cross-window merge |
| `loki_vl_proxy_patterns_snapshot_hits_total` | counter | none | `Low` | pattern snapshot fallback lookups that found cached payloads |
| `loki_vl_proxy_patterns_snapshot_misses_total` | counter | none | `Low` | pattern snapshot fallback lookups that missed |
| `loki_vl_proxy_patterns_snapshot_reused_total` | counter | none | `Low` | cached snapshot payloads actually reused in `/patterns` responses |
| `loki_vl_proxy_patterns_low_coverage_responses_total` | counter | none | `Low` | responses flagged as likely degraded by capped or incomplete mining coverage |

### Peer Cache Metrics

When the peer cache is enabled, `/metrics` appends these fleet-cache families (Prometheus scrape only). They mirror the counters in `PeerCache.Stats()`:

| Metric | Type | Labels | Cardinality | Description |
|---|---|---|---|---|
| `loki_vl_proxy_peer_cache_peers` | gauge | none | `Low` | remote peers currently in the fleet-cache ring, excluding self |
| `loki_vl_proxy_peer_cache_cluster_members` | gauge | none | `Low` | total ring members, including this instance |
| `loki_vl_proxy_peer_cache_replication_factor` | gauge | none | `Low` | replicas of every key, owner included (`-peer-replication-factor`) |
| `loki_vl_proxy_peer_cache_hits_total` | counter | none | `Low` | successful peer-cache fetches, from the owner or another replica |
| `loki_vl_proxy_peer_cache_backup_hits_total` | counter | none | `Low` | peer-cache fetches served by a replica other than the key's owner (owner down or without the key, or this instance is the owner); included in hits |
| `loki_vl_proxy_peer_cache_misses_total` | counter | none | `Low` | peer-cache lookups that missed on every replica asked |
| `loki_vl_proxy_peer_cache_fetch_duration_seconds` | histogram | `replica`, `outcome` | `Low` | duration of each peer-cache fetch by the replica asked (`owner`, `backup`) and its outcome (`hit`, `miss`, `error`); a fetch from a paused peer ends at `-peer-timeout` in the background (the read stopped waiting after the hedge delay), or earlier when another fetch's timeout suspends that peer |
| `loki_vl_proxy_peer_cache_read_hedges_total` | counter | `action` | `Low` | peer-cache reads whose replica had not sent response headers within the hedge delay: `next_replica` (the next replica was asked as well and the first answer taken) or `gave_up` (no replica left; the read went on as a miss after `-peer-read-hedge-max-delay`) |
| `loki_vl_proxy_peer_cache_read_hedge_delay_seconds` | gauge | — | `Low` | the current read hedge delay: twice the p99 of the measured peer header latencies, between 5 ms and `-peer-read-hedge-max-delay` (and half of `-peer-timeout`); 0 when hedging is off |
| `loki_vl_proxy_peer_cache_bulk_serve_streams_total` | counter | `outcome` | `Low` | [peer restore](disk-cache.md#restore-from-peers) streams this replica served, by how they ended: `done`, `budget` (the requester's byte budget), `purged` (a local purge), `stopped` (the requester went away, a write failed, its deadline passed or this replica began shutting down), `throttled` (paused under pressure longer than `-peer-bulk-serve-max-pause`) |
| `loki_vl_proxy_peer_cache_bulk_serve_rejected_total` | counter | `reason` | `Low` | peer restore requests this replica did not stream: `busy` (`-peer-bulk-serve-max-streams` in use; the requester asks again), `throttled` (the bulk governor is paused or under pressure; Retry-After 2 to 10 s), `restoring` (it restores from peers itself), `disabled`, `bad_request` |
| `loki_vl_proxy_peer_cache_bulk_serve_records_total`, `..._bytes_total` | counter | — | `Low` | records and key plus record bytes this replica sent in peer restore streams (under `-peer-bulk-serve-max-bytes-per-second`) |
| `loki_vl_proxy_peer_cache_bulk_serve_active` | gauge | — | `Low` | peer restore streams this replica serves now |
| `loki_vl_proxy_peer_cache_bulk_serve_rate_bytes_per_second` | gauge | — | `Low` | the rate the bulk governor lets this replica's restore streams send now (it starts at 2 MiB/s, grows without pressure up to `-peer-bulk-serve-max-bytes-per-second`, halves under pressure); 0 while idle or paused |
| `loki_vl_proxy_peer_cache_bulk_serve_state` | gauge | `state` | `Low` | 1 for the governor's state: `idle`, `ramping`, `ceiling`, `throttled`, `paused` |
| `loki_vl_proxy_peer_cache_bulk_serve_pressure_total` | counter | `signal` | `Low` | governor ticks (200 ms) that saw pressure, by signal: `scheduler_latency`, `cpu`, `gc`, `memory`, `request_latency`, `peer_latency`, `disk_latency`, `network` |
| `loki_vl_proxy_peer_cache_bulk_serve_rate_decreases_total`, `..._pauses_total`, `..._paused_seconds_total` | counter | — | `Low` | times pressure halved the rate, times a severe signal paused every stream, and the time they spent paused |
| `loki_vl_proxy_peer_cache_errors_total` | counter | none | `Low` | peer-cache fetch errors |
| `loki_vl_proxy_peer_cache_error_reason_total` | counter | `reason` | `Low` | peer-cache fetch errors by reason (emitted once any error has been recorded) |
| `loki_vl_proxy_peer_cache_write_through_pushes_total` | counter | none | `Low` | successful pushes to a key's replicas (one per replica) |
| `loki_vl_proxy_peer_cache_write_through_errors_total` | counter | none | `Low` | replica push errors |
| `loki_vl_proxy_peer_cache_push_too_large_total` | counter | none | `Low` | pushes skipped because the value is above the peers' accepted body size (8 MiB) |
| `loki_vl_proxy_peer_cache_peer_not_up_total` | counter | none | `Low` | refused connections to peers that had not answered since this process started: a peer still starting is skipped for 250 ms and tried again, without counting towards its breaker (reason `peer_not_up` in `peer_cache_error_reason_total` for lookups) |
| `loki_vl_proxy_peer_cache_push_peer_not_up_total` | counter | none | `Low` | buffered pushes to a peer that had not answered since this process started that were dropped (push buffer full, TTL ran out, or buffering off); the others are sent once it answers (also counted in `push_buffer_dropped_total`) |
| `loki_vl_proxy_peer_cache_push_throttled_total` | counter | none | `Low` | pushes dropped because the push queue was full while the push buffer is off (`-peer-push-buffer-max-entries=0`): at most 64 pushes run at once and 4,096 pushes or 64 MiB wait behind them; with the buffer on such pushes are buffered (`push_buffered_total{reason="queue_full"}`) |
| `loki_vl_proxy_peer_cache_push_buffered_total` | counter | `reason` | `Low` | pushes a peer could not take, kept in the push buffer to be replayed: `peer_unavailable` (breaker open or suspended), `peer_not_up` (still starting), `queue_full`, `push_failed` (transport error, timeout, `429`, `5xx`), `backlog` (joined the peer's earlier buffered pushes, to keep their order) |
| `loki_vl_proxy_peer_cache_push_buffer_coalesced_total` | counter | none | `Low` | buffered pushes that met a buffered value of the same key; the newer value is kept |
| `loki_vl_proxy_peer_cache_push_replayed_total` | counter | none | `Low` | buffered pushes delivered once their peer answered again; equal to buffered minus coalesced minus dropped once the buffer is empty |
| `loki_vl_proxy_peer_cache_push_buffer_dropped_total` | counter | `reason` | `Low` | buffered pushes given up: `full` (oldest of the largest backlog, above `-peer-push-buffer-max-entries`/`-max-bytes`, with one warning log line at most every 30 s), `expired` (under 5 s of TTL left), `peer_removed` (left the ring), `not_replica` (the ring moved the key), `rejected` (the peer answered a `4xx`), `closed` (shutdown), `disabled` (buffering off) |
| `loki_vl_proxy_peer_cache_push_buffer_entries` | gauge | none | `Low` | pushes waiting in the push buffer, all peers together; stays above 0 while a peer is down |
| `loki_vl_proxy_peer_cache_push_buffer_bytes` | gauge | none | `Low` | bytes of the values waiting in the push buffer |
| `loki_vl_proxy_peer_cache_push_pending` | gauge | none | `Low` | pushes to peers queued or being sent right now, replayed ones included (pushes in the push buffer are `_push_buffer_entries`); 0 once every write this replica made has reached its replicas or the buffer |
| `loki_vl_proxy_peer_cache_hot_index_requests_total` | counter | none | `Low` | peer hot-index requests |
| `loki_vl_proxy_peer_cache_hot_index_errors_total` | counter | none | `Low` | peer hot-index request errors |
| `loki_vl_proxy_peer_cache_read_ahead_prefetches_total` | counter | none | `Low` | successful hot read-ahead prefetches |
| `loki_vl_proxy_peer_cache_read_ahead_prefetch_bytes_total` | counter | none | `Low` | bytes prefetched by hot read-ahead |
| `loki_vl_proxy_peer_cache_read_ahead_budget_drops_total` | counter | none | `Low` | read-ahead candidates dropped by budget or size filters |
| `loki_vl_proxy_peer_cache_read_ahead_tenant_skips_total` | counter | none | `Low` | read-ahead candidates skipped by tenant fairness |

Cross-tier peer lookups are also visible as `loki_vl_proxy_cache_tier_*{tier="l3_peer"}`. `GET /_cache/peers` returns the current ring membership as JSON (see [Fleet Cache](fleet-cache.md)).

### Capability Metrics

The capability layer (see [capability gates](reference/capability-gates.md)) exposes the VictoriaLogs releases the proxy sees behind it and the state of every gate. Every label set is bounded: at most 16 releases, one series per gate, three verdicts per probe, and the client series are capped at 32 values per version label and 512 combinations (`other` beyond that).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `loki_vl_proxy_backend_version_info` | gauge | `version`, `flavour`, `source` | `1` per VictoriaLogs release seen within the capability window; the lowest one decides the gates |
| `loki_vl_proxy_backend_version_known` | gauge | none | `1` when the VictoriaLogs release is known (read from the backend or `-backend-version-url`, or declared with `-backend-version` and not contradicted by a probe); `0` when it is not, and the gates that need it stay off (alert `LokiVLProxyBackendVersionUnknown`) |
| `loki_vl_proxy_capability_gate` | gauge | `gate`, `side`, `source` | `1` when the gate is on; `source` is what decided it (`version`, `probe`, `both`, `implied`, `named`, `default`, `mismatch`) |
| `loki_vl_proxy_capability_mismatch_total` | counter | `gate` | times a feature probe contradicted the release for a gate |
| `loki_vl_proxy_capability_epoch` | gauge | | changes of the gate set in this process (cache keys carry the set's digest, not this counter) |
| `loki_vl_proxy_backend_feature_probe_total` | counter | `gate`, `verdict` | probe results (`on`, `off`, `inconclusive`); an inconclusive answer keeps the previous verdict |
| `loki_vl_proxy_client_profile_requests_total` | counter | `surface`, `grafana_version`, `datasource_version`, `drilldown_version` | requests by client profile (`unknown` when a request carries no version) |

With `-debug-vl-calls-header`, `X-Loki-VL-Query-Plan-Lowering` reports the configured mode (`on` or `off`). It does not certify that a plan served the request.
`X-Loki-VL-Query-Steps` reports the step lookup at header time, such as `cache=partial`, `cache=miss,admission=evaluator` or `eligibility=shape` when the shape was skipped.
`cache=fallback,fallback=root_gap_error` means a missing interval failed for a root query. The proxy evaluates the full window to select the original error and line.
`X-Loki-VL-Route` identifies the observed step evaluator, including the producer of a reused fragment.
Missing headers mean no observation. A miss does not establish a successful store. Later streaming failures and asynchronous stores are outside this snapshot.

With `-debug-vl-calls-header` every Loki read response also carries `X-Loki-VL-Capabilities` (the epoch, the digest and the gates that are on).

### Tenant and Client Metrics

These are the metrics to use when you want to identify the users or tenants actually causing backend load.

| Metric | Type | Labels | Cardinality | Description |
|---|---|---|---|---|
| `loki_vl_proxy_tenant_requests_total` | counter | `system`, `direction`, `tenant`, `endpoint`, `route`, `status` | `High (capped)` | request volume by tenant |
| `loki_vl_proxy_tenant_request_duration_seconds` | histogram | `system`, `direction`, `tenant`, `endpoint`, `route` | `High (capped)` | latency by tenant |
| `loki_vl_proxy_tenant_vl_calls_total` | counter | `tenant` | `High (capped)` | VictoriaLogs calls made for the tenant's client requests |
| `loki_vl_proxy_tenant_vl_duration_seconds_total` | counter | `tenant` | `High (capped)` | their summed time, to the end of the body (calls in parallel add up) |
| `loki_vl_proxy_tenant_vl_response_bytes_total` | counter | `tenant` | `High (capped)` | bytes VictoriaLogs returned for them |
| `loki_vl_proxy_tenant_vl_rows_total` | counter | `tenant` | `High (capped)` | log rows read from VictoriaLogs for them |
| `loki_vl_proxy_client_profile_requests_total` | counter | `system`, `direction`, `client`, `endpoint`, `route` | `High (capped)` | request volume by client identity |
| `loki_vl_proxy_client_response_bytes_total` | counter | `client` | `High (capped)` | response bytes by client |
| `loki_vl_proxy_client_status_total` | counter | `system`, `direction`, `client`, `endpoint`, `route`, `status` | `High (capped)` | final status breakdown by client |
| `loki_vl_proxy_client_inflight_requests` | gauge | `client` | `High (capped)` | current parallelism by client |
| `loki_vl_proxy_client_request_duration_seconds` | histogram | `system`, `direction`, `client`, `endpoint`, `route` | `High (capped)` | request latency by client |
| `loki_vl_proxy_client_query_length_chars` | histogram | `system`, `direction`, `client`, `endpoint`, `route` | `High (capped)` | query size outliers by client |
| `loki_vl_proxy_client_errors_total` | counter | `system`, `direction`, `endpoint`, `route`, `reason` | `Low` | categorized downstream client errors: `bad_request` (400 and other 4xx), `rate_limited` (429), `not_found` (404), `body_too_large` (413), `canceled` (499, the client went away) |

This is one of the main advantages of putting an explicit proxy between the
Grafana Loki datasource and VictoriaLogs: the read path becomes attributable.

Instead of only seeing aggregate datasource traffic, operators can see:

- which Grafana user or trusted client identity is generating load
- which tenant is hot
- which route is expensive for that client or tenant
- which client is producing the largest responses, longest queries, or most bad requests

### Grafana Client Visibility, Offenders, and User Patterns

When `-metrics.trust-proxy-headers=true` is enabled behind a trusted Grafana or
auth proxy, the proxy can turn northbound identity into durable read-path
signals without using raw datasource credentials as the end-user key.

That gives you:

- per-client request rate by route via `loki_vl_proxy_client_profile_requests_total`
- per-client latency by route via `loki_vl_proxy_client_request_duration_seconds`
- per-client response-volume visibility via `loki_vl_proxy_client_response_bytes_total`
- per-client query-size outlier visibility via `loki_vl_proxy_client_query_length_chars`
- per-client bad-request and error clustering via `loki_vl_proxy_client_status_total` and `loki_vl_proxy_client_errors_total`
- per-tenant volume and latency visibility via `loki_vl_proxy_tenant_*`, and the VictoriaLogs cost each tenant causes via `loki_vl_proxy_tenant_vl_*_total`

Those tenant and client identity series are opt-in. Set `-metrics.export-sensitive-labels=true` only on trusted scrape or OTLP paths where exposing identity labels is acceptable.

At log level, the same request can also carry:

- `enduser.id`
- `enduser.name`
- `enduser.source`
- `auth.source`
- `loki.tenant.id`
- `http.route`

Per-request by-type breakdown maps such as `upstream.calls_by_type` and
`proxy.operations_by_type` are emitted only at debug level. The default info-level
request logs keep aggregate counts while the detailed per-type visibility stays in
Prometheus/OTLP metrics. This avoids log-body field explosion in pipelines that
flatten structured JSON bodies into discoverable `message.*` fields.

That separation matters:

- `enduser.*` answers "which Grafana user or trusted client triggered this?"
- `auth.source` answers "which datasource auth mechanism was used on the request path?" (for example `basic_auth`; the Basic-Auth username is credential material and is never logged)
- `loki.tenant.id` answers "which tenant boundary did the request execute in?"

This is what makes offender analysis practical on the read path instead of only
looking at coarse IP-level traffic.

### Northbound and Southbound Auth Boundaries

The same proxy layer also improves trust separation between components.

| Boundary | Main controls | Why it matters operationally |
|---|---|---|
| Grafana or client -> proxy | `-auth.enabled`, `-tls-client-ca-file`, `-tls-require-client-cert`, trusted user headers with `-metrics.trust-proxy-headers` | Lets the proxy require tenant context, optionally require client certs, and attribute read traffic to the actual Grafana user or trusted upstream identity when sensitive metrics export is explicitly enabled. |
| Proxy -> VictoriaLogs | `-backend-basic-auth`, `-forward-authorization`, `-forward-headers` | Lets the lower layer keep its own auth boundary while the proxy preserves full Loki-client compatibility on the northbound side. |
| Proxy -> peer cache | `-peer-auth-token` | Prevents peer-cache reuse from becoming an unauthenticated east-west path. Required whenever peer discovery is configured; the proxy refuses to start without it unless `-peer-insecure-ip-allowlist=true` restores the legacy IP-only check. |
| Operator -> admin/debug endpoints | `-server.admin-auth-token`, `-admin-listen` | Protects admin and troubleshooting surfaces without weakening the main read path. Without a token, `/admin/*` and `/debug/*` live on the loopback `-admin-listen` address (default `127.0.0.1:3101`); when instrumentation, pprof or query analytics is enabled, the proxy refuses to start if those routes would be exposed on a non-loopback address without the token. |

The proxy sends derived context headers to VictoriaLogs on every request: the
trusted user when trusted proxy headers are enabled, otherwise the tenant
(`X-Scope-OrgID`) or the client address:

- `X-Loki-VL-Client-ID`
- `X-Loki-VL-Client-Source`

That gives the lower layer better context about who is really behind the read
traffic while still preserving datasource compatibility at the Grafana edge.

### Runtime and Process Metrics

The proxy also exports a lightweight built-in set of runtime and process/container health metrics.
App-scoped aliases are emitted with the `loki_vl_proxy_` prefix, while legacy `go_*` and `process_*` families remain for compatibility:

Grouped family rows below mean every concrete metric name in that family shares the same cardinality profile.

| Metric family | Labels | Cardinality | Description |
|---|---|---|---|
| `loki_vl_proxy_go_memstats_*`, `loki_vl_proxy_go_goroutines`, `loki_vl_proxy_go_gc_cycles_total`, `loki_vl_proxy_go_gc_duration_seconds` | none | `Low` | Go runtime health |
| `loki_vl_proxy_process_resident_memory_bytes`, `loki_vl_proxy_process_open_fds` | none | `Low` | process resource usage |
| `loki_vl_proxy_process_cpu_seconds_total` | none | `Low` | total user and system CPU time of the proxy process, in seconds |
| `loki_vl_proxy_process_cpu_usage_ratio` | `mode` | `Low` | CPU pressure split by `user`, `system`, `iowait` |
| `loki_vl_proxy_process_memory_*` | none | `Low` | total, free, available, usage ratio |
| `loki_vl_proxy_process_disk_*_bytes_total` | none | `Low` | disk I/O byte counters |
| `loki_vl_proxy_process_disk_*_operations_total` | none | `Low` | disk read/write operation counters |
| `loki_vl_proxy_process_network_*_bytes_total` | none | `Low` | network I/O counters |
| `loki_vl_proxy_process_pressure_*_{some,full}_ratio` | `window` | `Low` | Linux PSI gauges when available (`10s`, `60s`, `300s`) |

Legacy unprefixed compatibility aliases (`go_*`, `process_*`) follow the same label sets and cardinality profile as their `loki_vl_proxy_*` counterparts.

Kubernetes notes:
- These runtime/system metrics are read from `/proc` and do not require Kubernetes RBAC permissions.
- PSI metrics (`process_pressure_*`) depend on kernel support and may be absent on nodes without `/proc/pressure/*`.
- On startup, the proxy logs a system-metrics readiness check with missing families and remediation hints instead of failing silently.
- Host-scope reads (`stat`, `meminfo`, `pressure/{cpu,memory,io}`) use `-host-proc-root`; self/container-scope reads (`self/*`, `net/dev`) use `-proc-root` (both default to `/proc`). The chart leaves `systemMetrics.hostProc.enabled` off by default (no `hostPath` volume, so the pod passes Pod Security `restricted`), and the proxy then reads the host-scope files from the container's own `/proc`. Set `systemMetrics.hostProc.enabled=true` to mount only those five host files read-only under `/host/proc` and set `-host-proc-root=/host/proc`; this needs a namespace that allows `hostPath` volumes, and the chart never mounts the whole host `/proc`.
- For per-pod attribution in OTLP backends, set `OTEL_SERVICE_INSTANCE_ID` from pod name and `OTEL_SERVICE_NAMESPACE` from pod namespace (the upstream chart now injects these by default).
- CI includes a metric-name guard so new app metrics must stay under the `loki_vl_proxy_*` prefix unless explicitly allowlisted for compatibility.

### Cache reads per request

One **read** is one cache lookup of a client request reaching one storage tier,
whether the tier has the entry or not. A request's lookups are the ones
`loki_vl_proxy_request_fanout{kind="cache_lookup"}` counts; each reads the
attached tiers it reaches, in order, until one answers:

| The lookup | `l1_memory` | `l2_disk` | `l3_peer` |
|---|---|---|---|
| of the tier stack, answered from memory | 1 | 0 | 0 |
| of the tier stack, answered from disk | 1 | 1 | 0 |
| of the tier stack, answered by a peer, or by no tier | 1 | 1 if a disk cache is attached | 1 if a peer cache is attached |
| of memory only (hit, miss, expired entry) | 1 | 0 | 0 |
| of an expired entry after a backend failure (memory, then disk) | 1 | 1 if memory had no usable value and a disk cache is attached | 0 |
| of a disabled cache | 0 | 0 | 0 |

- A disk hit is copied into memory, so the next lookup of the key reads memory only.
- An `l2_disk` read is a lookup of the disk tier: its index may answer without touching the file, and a value still queued for writing is served from memory. The records read from the file are `loki_vl_proxy_cache_l2_read_seconds_count`, which also counts background and peer-serving reads and is not split by request.
- An `l3_peer` read is a lookup reaching the peer tier. No request is sent when this replica is the key's only owner or the owner's breaker is open, and lookups that wait on one in-flight peer fetch each count one read.
- Work shared by several requests counts for the request whose context runs it; a request waiting for it counts only its own lookups.
- Not counted: reads outside a client request (background refreshes and warm-ups, the restart and peer restore, requests peers send to this replica), reads after the request ended, the label and metadata inventory's internal presence checks, and the translation memo.

### VictoriaLogs savings and speedup

Every VictoriaLogs call is measured once, when its body closes: one call, its
time to the end of the body, its decoded bytes and, for raw queries
(`/select/logsql/query`), its log rows (one per line; stats and metadata calls
add no rows).

**How a request was served** (`served` label, one value per client request):

| `served` | The request |
|---|---|
| `cache` | made no VictoriaLogs call and hit a cache |
| `shared` | made no VictoriaLogs call: it got an identical request's answer, or its calls, while they were in flight (a follower of a request whose answer the response cache stored reads it from the cache once the leader ends, and counts a `response` reuse) |
| `partial` | made VictoriaLogs calls and also reused windows, stats buckets or shared calls |
| `vl` | made VictoriaLogs calls and reused nothing |
| `local` | made no VictoriaLogs call and reused nothing (an answer the proxy holds or computes alone) |
| `error` | answered 4xx or 5xx, kept apart so it never blurs a comparison |
| `shared_fleet` | made no VictoriaLogs call: the key's owner in the peer ring made it once for the fleet (`-fleet-flight`), and this replica stored and served the owner's answer |

Compare the latency of `cache` and `shared` with `vl` within one route only:
different routes do different work.

**What reuse avoided.** A reused answer counts once in
`loki_vl_proxy_vl_reuse_total`, at the tier that answered it:

| `layer` | The reused answer | `cost` |
|---|---|---|
| `response` | a whole client answer from the response cache | recorded when this replica built it since it started |
| `window` | one `query_range` log window | recorded when this replica built it since it started |
| `request_flight` | the answer of an identical client request in flight (`tier="in_flight"`) | recorded (the leader's work) |
| `held_failure` | a failure held for its class instead of asking again | recorded, unknown for a refusal held from a peer |
| `vl_call` | one VictoriaLogs call shared with identical calls in flight (`tier="in_flight"`) | recorded (the call's work) |
| `stats_extent` | stored stats buckets an answer read instead of asking for them, one per stored split used | recorded on the first split when the whole answer came from stored buckets and this replica measured the same call (same arguments and buckets) when it last read it from VictoriaLogs; unknown otherwise |
| `burst` | a Logs Drilldown field count read by another request's fused call (`tier="in_flight"`) | unknown |
| `fleet_flight` | the answer of the key's owner in the peer ring, which ran or joined the VictoriaLogs call for the fleet (`tier="l3_peer"`) | recorded when the owner's request made or shared the call (the owner's work), unknown when the owner read it from its cache |

For an answer with a recorded cost, the work measured while it was built is
added to `loki_vl_proxy_vl_avoided_{calls,seconds,bytes,rows}_total`:

- a whole answer's build work is the work its request made up to the store,
  including the work of calls it shared with an identical request in flight;
- a window's is the work made for that window;
- work avoided by reuse is never part of a build's work, so a request's own
  calls plus the work its reuse avoided never count one call twice.

The cost is `unknown`, and adds no avoided work, when this replica never
measured the build: an answer read from disk after a restart, read from a
peer, pushed by a peer, or whose slot in the bounded cost table (four slots per memory-tier entry of `-cache-max` and the response cache, at most 262144)
a newer answer took; stats buckets of an answer that also read VictoriaLogs, or
whose call this replica never read whole (one read stores many splits, and its
cost is not split over them); and burst reads. The replica that serves a peer read
counts nothing, so summed over a fleet each answer's work is counted once.
Avoided time is the time the calls took when the answers were built, not the
time VictoriaLogs would take now.

The caches not listed (labels, detected fields, volume, patterns, the label
inventory, probe results) count in `served="cache"` but not yet in
`loki_vl_proxy_vl_reuse_total`.

Useful queries over a range (`$__range`):

```promql
# VictoriaLogs calls client requests made, and the calls reuse avoided (recorded cost only)
sum(increase(loki_vl_proxy_served_vl_calls_total[$__range]))
sum(increase(loki_vl_proxy_vl_avoided_calls_total[$__range]))

# share of the calls that would otherwise have been sent
sum(increase(loki_vl_proxy_vl_avoided_calls_total[$__range]))
  / (sum(increase(loki_vl_proxy_served_vl_calls_total[$__range])) + sum(increase(loki_vl_proxy_vl_avoided_calls_total[$__range])))

# reuse with an unknown cost, shown apart
sum by (layer, tier) (increase(loki_vl_proxy_vl_reuse_total{cost="unknown"}[$__range]))

# share of client requests answered without any VictoriaLogs call
sum(increase(loki_vl_proxy_served_request_duration_seconds_count{served=~"cache|shared"}[$__range]))
  / sum(increase(loki_vl_proxy_served_request_duration_seconds_count{served!="error"}[$__range]))

# median latency by route and how the request was served
histogram_quantile(0.5, sum by (route, served, le) (rate(loki_vl_proxy_served_request_duration_seconds_bucket[$__range])))
```

VictoriaLogs calls made outside client requests (health and capability probes,
inventory refreshes, read-ahead, restores) are in
`loki_vl_proxy_requests_total{system="vl"}` and not in the `served_vl_*`
families. A comparison with Loki cannot be measured where no Loki runs next to
the proxy; it comes from the generated benchmark reports
([performance](performance.md)).

### PromQL Drilldowns For Slowness And Client Errors

Use these queries to quickly isolate downstream client pain, upstream slowness, and route-specific cache efficiency:

| Goal | Query |
|---|---|
| Downstream p95 latency by route | `histogram_quantile(0.95, sum(rate(loki_vl_proxy_request_duration_seconds_bucket{system="loki",direction="downstream"}[5m])) by (le, endpoint, route))` |
| Upstream p95 latency by route | `histogram_quantile(0.95, sum(rate(loki_vl_proxy_backend_duration_seconds_bucket{system="vl",direction="upstream"}[5m])) by (le, endpoint, route))` |
| Downstream 5xx rate by route | `sum(rate(loki_vl_proxy_requests_total{system="loki",direction="downstream",status=~"5.."}[5m])) by (endpoint, route)` |
| Client error ratio (each client request once; 499 apart) | `sum(rate(loki_vl_proxy_request_outcomes_total{direction="downstream",outcome="server_error"}[5m])) / sum(rate(loki_vl_proxy_request_outcomes_total{direction="downstream"}[5m]))` |
| VictoriaLogs calls the proxy stopped itself | `sum(rate(loki_vl_proxy_request_outcomes_total{direction="upstream",outcome="proxy_canceled"}[5m])) by (endpoint)` |
| Tenant p99 latency by route | `histogram_quantile(0.99, sum(rate(loki_vl_proxy_tenant_request_duration_seconds_bucket{system="loki",direction="downstream"}[5m])) by (le, tenant, endpoint, route))` |
| Route cache hit ratio | `sum(rate(loki_vl_proxy_cache_hits_by_endpoint{system="loki",direction="downstream"}[5m])) by (endpoint, route) / clamp_min(sum(rate(loki_vl_proxy_cache_hits_by_endpoint{system="loki",direction="downstream"}[5m])) by (endpoint, route) + sum(rate(loki_vl_proxy_cache_misses_by_endpoint{system="loki",direction="downstream"}[5m])) by (endpoint, route) + sum(rate(loki_vl_proxy_cache_shared_by_endpoint{system="loki",direction="downstream"}[5m])) by (endpoint, route), 1)` |
| Client bad_request by route | `sum(rate(loki_vl_proxy_client_errors_total{system="loki",direction="downstream",reason="bad_request"}[5m])) by (endpoint, route)` |
| VictoriaLogs calls per request, p95 by route | `histogram_quantile(0.95, sum(rate(loki_vl_proxy_request_fanout_bucket{kind="vl_call"}[5m])) by (le, route))` |
| Requests answered with no VictoriaLogs call | `sum(rate(loki_vl_proxy_request_fanout_bucket{kind="vl_call",le="0"}[5m])) by (route) / sum(rate(loki_vl_proxy_request_fanout_count{kind="vl_call"}[5m])) by (route)` |
| Cache lookups per request, p95 by route | `histogram_quantile(0.95, sum(rate(loki_vl_proxy_request_fanout_bucket{kind="cache_lookup"}[5m])) by (le, route))` |
| Share of request time in cache vs VictoriaLogs, by route | `sum(rate(loki_vl_proxy_request_phase_seconds_sum{phase="cache"}[5m])) by (route) / sum(rate(loki_vl_proxy_request_phase_seconds_sum{phase=~"cache\|vl\|proxy"}[5m])) by (route)` and the same with `phase="vl"` (`parse` and `translate` run inside `proxy`, so leave them out of the denominator) |
| Where the time goes (`cache`, `vl`, `proxy`, `shared_wait` add up to the request time; `parse` and `translate` are part of `proxy`) | `sum(rate(loki_vl_proxy_request_phase_seconds_sum{phase=~"cache\|vl\|proxy\|shared_wait"}[5m])) by (phase)` |
| Disk reads per request, mean by route | `sum(rate(loki_vl_proxy_cache_reads_per_request_sum{tier="l2_disk"}[5m])) by (route) / sum(rate(loki_vl_proxy_cache_reads_per_request_count{tier="l2_disk"}[5m])) by (route)` |
| How cold a new replica is (first minute) | `loki_vl_proxy_cache_hit_ratio_since_start{minutes="1"}` |
| p99 cache lookup time by tier | `histogram_quantile(0.99, sum(rate(loki_vl_proxy_cache_lookup_seconds_bucket{result="hit"}[5m])) by (le, tier))` |

For latency histograms, keep dashboards on `p50`, `p95`, and `p99` rather than averages. Averages hide tail latency incidents. For exact proxy-only overhead, use structured logs (`proxy.overhead_ms`) alongside the latency histograms; subtracting histogram quantiles is not mathematically reliable.

The packaged `Loki-VL-Proxy` dashboard includes a `Process Resources` row (Section 2) with:

- memory saturation and memory footprint/headroom
- CPU usage split by mode
- disk IOPS up/down and disk throughput up/down
- network up/down
- PSI pressure (cpu/memory/io)
- process RSS and open file descriptors by pod

The dashboard is organized into three collapsible sections:

**Section 1: SLO / SLI + Health** — SLO stat strip and SLI time-series for request rate, error rate, latency, cache hit ratio, and circuit breaker state.

**Section 2: Client → Proxy → VL + Resources (Operational)** — four rows covering all operational perspectives end-to-end:

- `Client-Side Loki API Visibility` — downstream request rate, errors by reason, query length
- `Proxy Internal Visibility` — proxy internals, internal operations by type and latency
- `Backend — VictoriaLogs Visibility` — upstream backend latency, duration by endpoint, upstream fanout
- `Process Resources` — memory, CPU, disk I/O, network, PSI pressure, RSS, open FDs

**Section 3: Deep Proxy Internals (Tuning & Visibility)** — six rows for deep investigation and tuning:

- `Cache Tiers (T0/L1/L2/L3)` — per-tier hit/miss/stale rates, cache size (objects and bytes), backend fallthrough
- `Peer Cache Fleet Distribution` — active peers, peer hit/miss, peer error breakdown
- `Query-Range Windowing & Prefilter` — window cache hit/miss, prefilter efficiency, retries, partial responses
- `Patterns Engine (Grafana Logs Drilldown)` — patterns in memory, cache keys, memory bytes, mining rate, persistence
- `HTTP Connection Lifecycle` — downstream connection state, transitions, rotations
- `Tenant Deep Dive` — per-tenant request rate, P99 latency, error rate

Suggested triage path:

1. Start on Section 1 (SLO / SLI) to confirm user-visible impact and overall health.
2. Move to Section 2, `Backend — VictoriaLogs Visibility` to separate upstream pressure from proxy-side issues.
3. Use Section 2, `Client-Side Loki API Visibility` to identify offending routes, clients, or tenants.
4. Drill into Section 3 to isolate cache tier behavior, windowing, peer distribution, and runtime resource bottlenecks.

The `Query-Range Windowing & Prefilter` row (Section 3) covers both windowing cache/tuning signals and long-range resilience KPIs:

- window fetch p50/p95 latency
- window merge p50/p95 latency
- window cache hit ratio
- adaptive window parallelism + EWMA latency/error
- prefilter kept/skipped rate
- retry/degraded-batch/partial-response rate
- prefilter hit ratio

Dashboard datasource notes:

- datasource variable regex is intentionally permissive (`/.*/`) so the dashboard works with scrape-backed and OTLP-backed metric datasources without renaming
- key stat panels use explicit zero fallbacks so dashboards remain readable during cold starts and low-traffic windows

### Active Backend E2E Healthchecks

`/ready` confirms backend reachability, but production health should also include synthetic end-to-end probes with real query traffic shape.

Recommended pattern:

1. Probe `/ready` every 15-30s for hard availability.
2. Run a lightweight synthetic `query_range` every 1-5m from inside the cluster.
3. Alert when synthetic query latency or error ratio breaches SLO even if `/ready` is green.

This catches backend partial degradation (slow scans, storage pressure, auth drift) earlier than readiness alone.

## Choosing Client Identity

Per-client metrics and request logs can use trusted upstream identity instead of only remote IP:

```bash
-metrics.trust-proxy-headers=true
```

When enabled, the proxy prefers:

1. Trusted user headers (`X-Grafana-User`, `X-Forwarded-User`, `X-Webauth-User`, `X-Auth-Request-User`)
2. tenant
3. trusted forwarded client IP (`X-Forwarded-For`)
4. remote IP

Datasource/basic-auth credentials are not used as end-user identity; request logs record only the auth mechanism as `auth.source`.
Only enable trusted proxy headers when the proxy sits behind a trusted auth proxy or Grafana instance.

## Integration Examples

### OpenTelemetry Collector: scrape `/metrics` and export OTLP

```yaml
receivers:
  prometheus:
    config:
      scrape_configs:
        - job_name: loki-vl-proxy
          scrape_interval: 15s
          static_configs:
            - targets: ["loki-vl-proxy:9091"]  # chart metrics port; use the -listen port if -metrics-listen is unset

processors:
  batch: {}

exporters:
  otlphttp:
    endpoint: https://otel-gateway.example.com
    headers:
      Authorization: Bearer ${OTLP_TOKEN}

service:
  pipelines:
    metrics:
      receivers: [prometheus]
      processors: [batch]
      exporters: [otlphttp]
```

### OpenTelemetry Collector: collect JSON logs from container stdout

```yaml
receivers:
  filelog:
    include:
      - /var/log/containers/*loki-vl-proxy*.log
    operators:
      - type: json_parser

processors:
  batch: {}

exporters:
  otlphttp:
    endpoint: https://otel-gateway.example.com

service:
  pipelines:
    logs:
      receivers: [filelog]
      processors: [batch]
      exporters: [otlphttp]
```

### Vector: ship structured JSON logs

```toml
[sources.proxy_logs]
type = "kubernetes_logs"

[transforms.proxy_json]
type = "remap"
inputs = ["proxy_logs"]
source = '''
. = parse_json!(string!(.message))
'''

[sinks.proxy_otlp]
type = "opentelemetry"
inputs = ["proxy_json"]
protocol.type = "http"
protocol.uri = "https://otel-gateway.example.com/v1/logs"
```

### Fluent Bit: tail container logs and keep JSON structure

```ini
[INPUT]
    Name              tail
    Path              /var/log/containers/*loki-vl-proxy*.log
    Parser            docker
    Tag               loki_vl_proxy

[FILTER]
    Name              parser
    Match             loki_vl_proxy
    Key_Name          log
    Parser            json

[OUTPUT]
    Name              opentelemetry
    Match             loki_vl_proxy
    Host              otel-collector
    Port              4318
    Logs_uri          /v1/logs
```

## Recommended Dashboards and Alerts

Start with:

- request rate and error rate by `endpoint`
- backend latency p95/p99 by `endpoint`
- cache hit ratio overall and by `endpoint`
- top `client` by request rate, bytes, and query length
- top `tenant` by request volume and latency
- circuit breaker state
- process RSS and open file descriptors

### Dashboard Catalog

| Dashboard | Source | Primary use |
|---|---|---|
| [`dashboard/loki-vl-proxy.json`](../dashboard/loki-vl-proxy.json) | Prometheus metrics | Service health, SLOs, cache and endpoint latency trends; the "Versions and capabilities" row shows the VictoriaLogs release, the gates and the client versions in use |

#### Metrics Dashboard Setup (Scrape and OTLP Push)

The metrics dashboard includes a `Datasource` variable and works with either metric transport mode:

- Prometheus scrape (`/metrics` + `ServiceMonitor`)
- OTLP push (`-otlp-endpoint=...`) into a Prometheus-compatible backend

Recommended setup:

1. Point `Datasource` to any Prometheus-compatible datasource that contains `loki_vl_proxy_*` metrics.
2. For scrape mode, use the datasource fed by your `ServiceMonitor`/Prometheus scrape pipeline.
3. For OTLP push mode, use the datasource fed by your OTLP metrics pipeline.
4. VictoriaMetrics can be used for both modes when it receives both scrape and OTLP streams.

Transport checklist:

- Scrape mode:
  - `-server.register-instrumentation=true` (binary default is `false`; the chart sets `true`)
  - Helm: `serviceMonitor.enabled=true`, scraping the `metrics` Service port (`extraArgs.metrics-listen`, default `:9091`) with `honorLabels: true` ([why](#scrape-label-collisions-endpoint))
  - Helm with the default `networkPolicy.enabled=true`: also set `networkPolicy.monitoringNamespace` (or `networkPolicy.monitoringFrom`, or an explicit `networkPolicy.monitoringAllowAll=true`), otherwise templating fails
- OTLP push mode:
  - `-otlp-endpoint` configured
  - push-only (optional): `-server.register-instrumentation=false`; with the chart also set `service.metrics.enabled=false` and clear `extraArgs.metrics-listen`, because the chart and the binary both refuse a metrics listener without instrumentation

Quick validation in Grafana Explore against the selected datasource:

```promql
loki_vl_proxy_uptime_seconds
```

If this query has data, the `Loki-VL-Proxy Metrics` dashboard should populate out of the box.

High-signal alert ideas:

- `5xx` rate rising on query endpoints
- cache hit ratio collapsing
- backend latency p95 breaching SLO
- a single `client` dominating bytes or query length
- circuit breaker opening repeatedly

The packaged alert set and incident procedures live in:

- [`alerting/loki-vl-proxy-prometheusrule.yaml`](../alerting/loki-vl-proxy-prometheusrule.yaml) — 15 alerts rendered by the Helm chart as a `PrometheusRule` (`prometheusRule.enabled=true`), each with a `runbook_url`
- [`alerting/loki-vl-proxy-alerting-rules.yaml`](../alerting/loki-vl-proxy-alerting-rules.yaml) — 16 alerts as a plain rule-group file for Prometheus, vmalert or Grafana alerting (thresholds to adjust; no runbook links, and the per-tenant alerts need `-metrics.export-sensitive-labels=true`)
- [`docs/runbooks/alerts.md`](runbooks/alerts.md)

## Notes

- OTLP push and Prometheus scrape share the same important proxy metrics and metric names.
- The OTLP export is intentionally lightweight and does not pull in the full OpenTelemetry Go SDK.
- Structured logs are already safe for JSON ingestion; agents can forward them directly or transform them into OTLP logs.

### Verify traces with VictoriaTraces and Grafana

The optional E2E overlay runs one VictoriaTraces server and an isolated
proxy with tracing enabled. The existing Grafana instance gets two built-in
datasources. Both read that server. Jaeger uses `/select/jaeger` and Tempo
uses `/select/tempo`. The latter implements an [experimental API subset](https://docs.victoriametrics.com/victoriatraces/querying/).
The trace lookup check does not imply support for every TraceQL operation.
No separate Jaeger server, Tempo server or collector is required.

From a clean E2E environment, run the following commands.

```sh
cd test/e2e-compat
export COMPOSE_FILE=docker-compose.yml:docker-compose.tracing.yml
docker compose up -d --build --wait victorialogs victoriatraces loki-vl-proxy proxy-traced grafana
python3 verify_tracing.py
```

The `otel-edge` CI group checks both Grafana datasource health endpoints,
then reads labels twice. The first request needs VictoriaLogs. The exact
repeat must hit cache without upstream spans. The test fetches both traces
through Grafana, checks the remote parent and matches the complete set of
server and client spans to the structured request and upstream logs.
Only the phase and span counts appear in the summary.
In Grafana Explore, choose either VictoriaTraces datasource and search
by the request log's `trace.id`. Match `span.id` to inspect one operation.
