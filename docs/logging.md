---
sidebar_label: Logging
description: Every log line of loki-vl-proxy, its level, its limits and flags, the keys it carries, how to find a failed request, and the rules for changing logs.
---

# Logging

This page is the one place for everything about the proxy's own logs: which lines exist, which are limited and by
which flag, the keys they carry, how to find a failed request, and the rules a change to logs follows. Metrics
carry the counts, and logs carry the detail of one event. See [Observability](observability.md) for the metrics,
the dashboard and the alert rules.

## How a line looks

The proxy writes one JSON object per line to standard output. The message is the line's `body` (a short text or a
fixed name such as `request`) and the level is its severity. A key is a lower-case name: a dotted OpenTelemetry
style name (`http.route`) or a snake_case name (`duration_ms`). A value is a string, a number or a boolean.
The body names the event. The keys carry the details.

Set the level with `-log-level` (`debug`, `info`, `warn`, `error`, default `info`).

## What limits the logs today

| Line | Limit | Flag |
|---|---|---|
| `request` | An adaptive sampler. At or below `-log-rate-threshold` requests per second (default `10`) every request is logged. Above it, OK requests are replaced by one `request_digest` line every `-log-stats-interval` (default `10s`). Errors: all are logged when quiet. When busy, the first of each status code is logged and the rest are counted in the digest. | `-log-rate-threshold`, `-log-stats-interval`, `-log-request-sample-rate` (log 1 in N OK requests) |
| `request_digest` | One line per interval. | `-log-stats-interval` |
| `slow_request` | Never sampled: written whatever the sampling, when a request lasts at least the threshold. The metric `loki_vl_proxy_slow_requests_total` counts it even when the line is off. | `-slow-query-threshold` (default `3s`), `-slow-query-log-level`, `-slow-query-log-raw-queries` |
| `slow_upstream_request` | Never sampled: one VictoriaLogs call that lasts at least the threshold, timed to the end of its body. | `-slow-upstream-threshold` (default `2s`), `-slow-query-log-level` |
| `upstream_request` | No limit. One line per VictoriaLogs call: `INFO` below 400, `WARN` for a 4xx, `ERROR` for a 5xx or a transport failure. A request that makes 58 calls writes 58 lines. The backend health probe writes one line per probe. | `-log-compact` (opt-in, see below) and `-log-level` |
| `backend_body_read` | `DEBUG` for a routine call, so an `INFO` log does not hold it. | `-log-level debug` |
| Other lines (table below) | No limit. Most are start-up, background and cache events. | `-log-level` |

A caller that logs one line for a whole operation sets the context key `quietUpstreamFailuresKey`. A failed call
inside that operation is then logged at `DEBUG` and the caller writes the one line. Today only the stream label
names refresh sets it.

## Options that write fewer lines

Every default is the output of earlier releases. One flag turns on the quieter output.

| Flag | Default | Effect when `true` |
|---|---|---|
| `-log-compact` | `false` | 1. A slow request that succeeds writes one `slow_request` line that holds every field of its `request` line. The `request` line is not written beside it. A request that fails keeps its `request` line (`WARN` for a 4xx, `ERROR` for a 5xx) and also writes its slow line. 2. A background VictoriaLogs call that ends by cancel or timeout is logged at `WARN`, not `ERROR`, on its one `upstream_request` line. When that call is also slow, the line carries the slow keys (`slow.threshold_ms`, `vl.query`, `vl.window`, `vl.body_bytes`, `vl.body_outcome`) and no `slow_upstream_request` line is written. A call that fails in a client request stays `ERROR`. 3. The `upstream_request` line of a call VictoriaLogs answered below 400 is logged at `DEBUG`. |

To restore the earlier output, leave `-log-compact` unset or set it to `false`. To see the routine
`upstream_request` lines with `-log-compact`, set `-log-level debug`.

With `-log-compact` the metrics, the `request_digest` counts and `loki_vl_proxy_slow_requests_total` stay the same.
With `-log-compact`, or with `-log-field-schema` set to `both` or `otel`, the `upstream_request` line of a call that
does not belong to a client request (a background refresh, a start-up probe, or work that outlives its request) also
carries `proxy.background=true`. The `slow_upstream_request` line already carried it. Without these flags the line is
as it was.

## Table of log lines

The columns: the body, the level, when the line is written, whether it is limited and by which flag, the main keys,
and the OpenTelemetry convention status (`follows`, `partial`, `none`, or `unverified`). The status comes from the
OpenTelemetry semantic conventions as the author knows them (HTTP, URL, network, server, user agent and error
groups). It was not re-checked against the live registry for this page, so a `partial` or `unverified` entry
is a prompt to check, not a finding.

### Lines about client traffic and VictoriaLogs calls

| Body | Level | When | Limited by | Main keys | OTel convention |
|---|---|---|---|---|---|
| `request` | `INFO`; `WARN` for 4xx; `ERROR` for 5xx | One per client request | Adaptive sampler (`-log-rate-threshold`, `-log-request-sample-rate`). Errors are always logged when quiet. | `http.route`, `url.path`, `http.request.method`, `http.response.status_code`, `loki.request.type`, `loki.tenant.id`, `loki.query` (first 200 bytes), `cache.result`, `proxy.duration_ms`, `upstream.calls`, `flow.*`, `enduser.*`, `client.address` | partial: the HTTP keys follow, the `loki.*`, `proxy.*`, `upstream.*` and `flow.*` keys have no standard |
| `trace_export_incomplete` | `WARN` | The exporter dropped a request group, failed to send a batch or received a partial rejection | Once per reporting interval with losses and on final flush | `requests` | none |
| `request_digest` | `INFO` | A summary every `-log-stats-interval` | One per interval | `requests.total`, `requests.ok`, `requests.errors`, `latency.avg_ms`, `cache.hit_pct` | none |
| `slow_request` | `WARN` (`-slow-query-log-level`) | A request at or over `-slow-query-threshold` | Never sampled | The `request` keys that a slow line holds, `slow.threshold_ms`, `proxy.steps`, `flow.*`, `vl.account_id`, `vl.project_id` | partial: as `request`; `proxy.steps` is a list of maps (not flat) |
| `slow_upstream_request` | `WARN` (`-slow-query-log-level`) | One VictoriaLogs call at or over `-slow-upstream-threshold` | Never sampled | `http.route`, `slow.threshold_ms`, `vl.query`, `vl.window`, `vl.body_bytes`, `vl.body_outcome`, `http.parent_route`, `proxy.background` | partial |
| `upstream_request` | `INFO` below 400; `WARN` for 4xx; `ERROR` for 5xx or a transport failure (with `-log-compact`: `DEBUG` below 400, and `WARN` for a background cancel or timeout) | One per VictoriaLogs call, when its response arrives or the call fails | None by default. `-log-compact`. | `http.route`, `http.request.method`, `http.response.status_code`, `server.address`, `server.port`, `error.type`, `error.message`, `event.duration`, `proxy.background` | partial: the HTTP and server keys follow, `error.message` is not the standard `exception.message` |
| `backend_body_read` | `DEBUG`; `WARN` for a timeout or an error | A VictoriaLogs response body is closed | Level only | `backend.route`, `outcome`, `decoded_bytes`, `elapsed_seconds` | none |
| `capability set changed`, `capability mismatch` | `INFO`, `WARN` | The VictoriaLogs capability gates change | One per change | `capability.*` | none |

### All other lines

The lines below are written by the proxy and its caches. The level is the call's level in the source. `varies`
means the level is a value computed at the call. None of these lines has a limit beyond `-log-level`.
The key index below lists the keys by source file.

| Body | Level | Source file | OTel convention |
|---|---|---|---|

| `DELETE cancel` | WARN | `internal/proxy/delete_api.go` | none: an application event |
| `DELETE request` | WARN | `internal/proxy/delete_api.go` | none: an application event |
| `DELETE started` | WARN | `internal/proxy/delete_api.go` | none: an application event |
| `DELETE tombstone from VictoriaLogs' task list` | WARN | `internal/proxy/delete_tombstones.go` | none: an application event (a running delete task this replica did not hold, found in `/delete/active_tasks`) |
| `DELETE tombstone from peer` | WARN | `internal/proxy/delete_tombstones.go` | none: an application event (a delete request a peer accepted, pushed over the peer cache) |
| `delete tombstones synced` | INFO | `internal/proxy/delete_tombstones.go` | none: once per sync with VictoriaLogs' task list that changed the set (every `-delete-tombstone-sync-interval`) |
| `delete tombstones: VictoriaLogs' task list not read; the set is kept` | WARN | `internal/proxy/delete_tombstones.go` | none: when a sync fails with an error text the last one did not have (a list refused every minute for the same reason is one line) |
| `delete tombstones: VictoriaLogs' task list read again` | INFO | `internal/proxy/delete_tombstones.go` | none: once, when a sync succeeds after a failed one |
| `VL request` | DEBUG | `internal/proxy/backend.go` | none: an application event |
| `VictoriaLogs call failed, retrying` | WARN | `internal/proxy/backend_retry.go` | none: an application event |
| `VictoriaLogs response aborted after its headers` | ERROR | `internal/proxy/backend_response_guard.go` | none: an application event |
| `ambiguous label alias for targetLabels; using first candidate` | DEBUG | `internal/proxy/label_handlers.go` | none: an application event |
| `auth users file pins tenants but tenancy is off (Loki's single-tenant mode): every user reads the backend default tenant; turn tenancy on to separate them` | WARN | `internal/proxy/proxy.go` | none: an application event |
| `backend feature probe failed` | DEBUG | `internal/proxy/backend_capabilities.go` | none: an application event |
| `backend response exceeds the decoded size limit` | WARN | `internal/proxy/backend_response_guard.go` | none: an application event |
| `backend version compatibility check partial` | WARN | `internal/proxy/backend.go` | none: an application event |
| `backend version compatibility check passed` | INFO | `internal/proxy/backend.go` | none: an application event |
| `backend version compatibility check skipped` | WARN | `internal/proxy/backend.go` | none: an application event |
| `backend version compatibility check unavailable` | WARN | `internal/proxy/backend.go` | none: an application event |
| `backend version is below the supported VictoriaLogs lines` | WARN | `internal/proxy/backend_capabilities.go` | none: an application event |
| `backend version metrics probe failed` | DEBUG | `internal/proxy/backend_version_source.go` | none: an application event |
| `backend version read failed` | WARN | `internal/proxy/backend_version_source.go` | none: an application event |
| `background detected_field_values refresh failed` | DEBUG | `internal/proxy/cache_keys.go` | none: an application event |
| `background detected_fields refresh failed` | DEBUG | `internal/proxy/cache_keys.go` | none: an application event |
| `background detected_labels refresh failed` | DEBUG | `internal/proxy/cache_keys.go` | none: an application event |
| `background label inventory read failed` | DEBUG | `internal/proxy/metadata_inventory.go` | none: an application event |
| `background label values refresh failed` | DEBUG | `internal/proxy/label_metadata.go` | none: an application event |
| `background labels refresh failed` | DEBUG | `internal/proxy/label_metadata.go` | none: an application event |
| `background volume refresh failed` | DEBUG | `internal/proxy/volume.go` | none: an application event |
| `cache hand-over cleanup failed` | WARN | `internal/cache/disk_handover.go` | none: an application event |
| `cache hand-over dropped: the disk cache was written after the shutdown flush` | INFO | `internal/cache/disk_handover.go` | none: an application event |
| `cache hand-over manifest rejected` | WARN | `internal/cache/disk_handover.go` | none: an application event |
| `cache hand-over manifest write failed` | WARN | `internal/cache/disk_handover.go` | none: an application event |
| `cache keys digest credentials under a per-process key: entries scoped by credentials are not reused after a restart or by other replicas; set -cache-key-secret (or -peer-auth-token) to the same value on every replica to keep them` | WARN | `internal/proxy/proxy.go` | none: an application event |
| `cache restore read failed` | WARN | `internal/cache/disk_restore.go` | none: an application event |
| `cache restore read-ahead unavailable` | DEBUG | `internal/cache/disk_restore_readahead.go` | none: an application event |
| `cache warm error` | DEBUG | `internal/cache/warmer.go` | none: an application event |
| `cold routing decision` | DEBUG | `internal/proxy/cold_dispatch.go` | none: an application event |
| `cold storage routing enabled` | INFO | `internal/proxy/proxy.go` | none: an application event |
| `declared backend version differs from the version read; the lower one decides the gates` | WARN | `internal/proxy/backend_version_source.go` | none: an application event |
| `disk cache flush failed` | WARN | `internal/cache/disk_batch.go` | none: an application event |
| `disk cache index rebuilt` | INFO | `internal/cache/disk.go` | none: an application event |
| `disk cache purge failed` | WARN | `internal/cache/disk.go` | none: an application event |
| `fleet flight request from a peer` | DEBUG | `internal/proxy/fleet_flight_guard.go` | none: an application event |
| `fleet flight request refused` | WARN | `internal/proxy/fleet_flight_guard.go` | none: an application event |
| `fleet flight: a peer sent more requests than -fleet-flight-peer-rate; they are answered by the peer itself` | WARN | `internal/proxy/fleet_flight_guard.go` | none: an application event |
| `invalid derived field regex` | WARN | `internal/proxy/stream_processing.go` | none: an application event |
| `label cache warmed from VL` | DEBUG | `internal/proxy/label_metadata.go` | none: an application event |
| `label cache warmup aborted: VL not ready within deadline` | DEBUG | `internal/proxy/label_metadata.go` | none: an application event |
| `label cache warmup deferred: backend busy` | DEBUG | `internal/proxy/label_metadata.go` | none: an application event |
| `label cache warmup failed` | DEBUG | `internal/proxy/label_metadata.go` | none: an application event |
| `label cache warmup pass ended` | DEBUG | `internal/proxy/label_metadata.go` | none: an application event |
| `label cache warmup skipped: metadata-scan limiter closed` | DEBUG | `internal/proxy/label_metadata.go` | none: an application event |
| `label cache window warmed from peer` | DEBUG | `internal/proxy/label_metadata.go` | none: an application event |
| `label values index disk restore failed` | WARN | `internal/proxy/label_index.go` | none: an application event |
| `label values index peer warm failed` | WARN | `internal/proxy/label_index.go` | none: an application event |
| `label values index peer warm timed out` | WARN | `internal/proxy/label_index.go` | none: an application event |
| `label values index persistence after peer warm failed` | WARN | `internal/proxy/label_index.go` | none: an application event |
| `label values index restored from disk` | INFO | `internal/proxy/label_index.go` | none: an application event |
| `label values index snapshot persisted` | INFO | `internal/proxy/label_index.go` | none: an application event |
| `label values index warmed from peers` | INFO | `internal/proxy/label_index.go` | none: an application event |
| `label values peer warm fetch failed` | DEBUG | `internal/proxy/label_index.go` | none: an application event |
| `label values response exceeds -label-values-max-response-bytes` | WARN | `internal/proxy/metadata_inventory.go` | none: an application event |
| `lowering shadow panicked` | ERROR | `internal/proxy/lowering_shadow.go` | none: an application event |
| `lowering shadow: the lowering differs from the proxy's route` | WARN | `internal/proxy/lowering_shadow_evaluated.go` | none: an application event |
| `lowering shadow: the lowering differs from the string translator` | WARN | `internal/proxy/lowering_shadow.go` | none: an application event |
| `metadata inventory warm failed` | DEBUG | `internal/proxy/metadata_inventory_warm.go` | none: an application event |
| `multi-tenant sub-request failed, failing the request` | WARN | `internal/proxy/multitenant.go` | none: an application event |
| `named backend version contradicted by a feature probe; it is not used` | WARN | `internal/proxy/backend_version_source.go` | none: an application event |
| `patterns owner forward failed` | DEBUG | `internal/proxy/patterns_owner.go` | none: an application event |
| `patterns peer warm fetch failed` | DEBUG | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns snapshot backup enabled` | INFO | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns snapshot deduplicated` | INFO | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns snapshot disk restore failed` | WARN | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns snapshot of an earlier version not restored` | INFO | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns snapshot peer warm failed` | WARN | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns snapshot peer warm timed out` | WARN | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns snapshot persisted` | INFO | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns snapshot persistence after peer warm failed` | WARN | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns snapshot restored from disk` | INFO | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns snapshot warmed from peers` | INFO | `internal/proxy/patterns_persistence.go` | none: an application event |
| `patterns source read failed` | DEBUG | `internal/proxy/patterns.go` | none: an application event |
| `patterns window fetch failed` | DEBUG | `internal/proxy/patterns.go` | none: an application event |
| `patterns window source read failed` | DEBUG | `internal/proxy/patterns.go` | none: an application event |
| `peer bulk restore serving throttled` | INFO | `internal/cache/peer_bulk_governor.go` | none: an application event |
| `peer cache push buffer full: dropping the oldest buffered pushes; the replicas that miss them fetch them from another replica or VictoriaLogs on first lookup` | WARN | `internal/cache/peer_push_buffer.go` | none: an application event |
| `peer cache replayed the pushes buffered for a peer` | INFO | `internal/cache/peer_push_buffer.go` | none: an application event |
| `peer cache updated` | INFO | `internal/cache/peer.go` | none: an application event |
| `peer discovery failed` | WARN | `internal/cache/peer.go` | none: an application event |
| `periodic label values index persistence failed` | WARN | `internal/proxy/label_index.go` | none: an application event |
| `periodic patterns snapshot persistence failed` | WARN | `internal/proxy/patterns_persistence.go` | none: an application event |
| `query request` | DEBUG | `internal/proxy/proxy.go` | none: an application event |
| `query_range request` | DEBUG | `internal/proxy/proxy.go` | none: an application event |
| `query_range returning partial response after retryable batch failure` | WARN | `internal/proxy/query_range_windowing.go` | none: an application event |
| `query_range single-window retrying after batch failure` | WARN | `internal/proxy/query_range_windowing.go` | none: an application event |
| `query_range span read failed; reading windows one by one` | WARN | `internal/proxy/query_range_windowing.go` | none: an application event |
| `query_range window fetch retrying` | WARN | `internal/proxy/query_range_windowing.go` | none: an application event |
| `query_range window prefilter unavailable; using full window set` | DEBUG | `internal/proxy/query_range_windowing.go` | none: an application event |
| `query_range windowed batch backoff` | WARN | `internal/proxy/query_range_windowing.go` | none: an application event |
| `query_range windowed fetch failed` | WARN | `internal/proxy/query_range_windowing.go` | none: an application event |
| `request error` (fixed pipe memory refusals from a gateway carry `code=502`, `kind=backend_failed`, `msg_id=backend-memory-limit`) | varies: INFO below 400, WARN for 4xx, ERROR for 5xx | `internal/proxy/http_utils.go`, `internal/proxy/tenant_header.go` | none: an application event |
| `response cache hand-over flush failed` | WARN | `internal/proxy/cache_handover.go` | none: an application event |
| `response cache hand-over flushed` | INFO | `internal/proxy/cache_handover.go` | none: an application event |
| `response cache restore from peers started` | INFO | `internal/proxy/cache_handover.go` | none: an application event |
| `response cache restored from peers` | varies | `internal/proxy/cache_handover.go` | none: an application event |
| `response cache warm-up progress` | INFO | `internal/proxy/cache_handover.go` | none: an application event |
| `response cache warm-up started` | INFO | `internal/proxy/cache_handover.go` | none: an application event |
| `response cache warm-up will not finish before its timeout (-cache-startup-warm-timeout); the hottest entries are restored first` | WARN | `internal/proxy/cache_handover.go` | none: an application event |
| `response cache warmed from the restart hand-over` | varies | `internal/proxy/cache_handover.go` | none: an application event |
| `root bucket merge: the stats read failed, the raw evaluator answers` | DEBUG | `internal/proxy/bare_root_bucket_merge.go` | none: an application event |
| `series response exceeds -series-max-response-bytes` | WARN | `internal/proxy/series_union.go` | none: an application event |
| `serving stale cached response after backend failure` | WARN | `internal/proxy/cache_keys.go` | none: an application event |
| `stream label names refresh failed; queries keep the last known names` | WARN | `internal/proxy/plain_stream_labels.go` | none: an application event |
| `streamed answer aborted after the response started` | varies | `internal/proxy/answer_stream.go` | none: an application event |
| `streamed log query aborted after the response started` | varies | `internal/proxy/stream_processing.go` | none: an application event |
| `tail backend call failed, retrying` | DEBUG | `internal/proxy/tail_retry.go` | none: an application event |
| `tail backend poll failed, retrying` | DEBUG | `internal/proxy/tail.go` | none: an application event |
| `tail connected` | DEBUG | `internal/proxy/tail.go` | none: an application event |
| `tail ended with a backend error` | DEBUG | `internal/proxy/tail.go` | none: an application event |
| `tail history skipped` | DEBUG | `internal/proxy/tail.go` | none: an application event |
| `tail rows skipped` | DEBUG | `internal/proxy/tail.go` | none: an application event |
| `target label inventory lookup failed; falling back to direct mapping` | DEBUG | `internal/proxy/label_handlers.go` | none: an application event |
| `tenant refused` | WARN | `internal/proxy/middleware.go` | none: an application event |
| `the feature probes show a VictoriaLogs newer than the named release; the gates above it are off, update it` | WARN | `internal/proxy/backend_version_source.go` | none: an application event |
| `timeout waiting for label values persistence loop stop` | WARN | `internal/proxy/label_index.go` | none: an application event |
| `timeout waiting for patterns persistence loop stop` | WARN | `internal/proxy/patterns_persistence.go` | none: an application event |
| `translated query` | DEBUG | `internal/proxy/proxy.go` | none: an application event |
| `unsupported backend version allowed by override` | WARN | `internal/proxy/backend.go` | none: an application event |
| `websocket ping failed, client disconnected` | DEBUG | `internal/proxy/tail_retry.go` | none: an application event |
| `websocket upgrade failed` | ERROR | `internal/proxy/tail.go` | none: an application event |
| `websocket write failed, client disconnected` | DEBUG | `internal/proxy/tail.go` | none: an application event |

## Key index

Every key a log site of the proxy writes is in this table. The guard test `TestLogSitesKeysAreInTheDocsAndFlat`
fails when a key is missing from it, when a key is not a lower-case dotted or snake_case name, and
`TestLogSitesLineBodiesAreInTheDocs` fails for a missing line body. The shape is `scalar` unless the table says
otherwise. A unit is in the key's name where one applies (`_ms`, `_bytes`, `_seconds`).

| Key | Source files | Shape | OTel convention |
|---|---|---|---|
| `added` | `delete_tombstones.go` | scalar | none |
| `attempt` | `backend_retry.go`, `query_range_windowing.go` | scalar | unverified |
| `auth.source` | `query_translation.go` | scalar | none |
| `backend` | `proxy.go` | scalar | none |
| `backend.capability_profile` | `backend.go`, `backend_capabilities.go` | scalar | none |
| `backend.route` | `backend_read_observation.go`, `backend_response_guard.go`, `metadata_inventory.go`, `series_union.go` | scalar | none |
| `backend.version.declared` | `backend_version_source.go` | scalar | none |
| `backend.version.effective` | `backend_version_source.go` | scalar | none |
| `backend.version.named` | `backend_version_source.go` | scalar | none |
| `backend.version.raw` | `backend.go` | scalar | none |
| `backend.version.read` | `backend_version_source.go` | scalar | none |
| `backend.version.rejected` | `backend_version_source.go` | scalar | none |
| `backend.version.semver` | `backend.go`, `backend_capabilities.go` | scalar | none |
| `backend.version.source` | `backend.go` | scalar | none |
| `backoff` | `query_range_windowing.go` | scalar | none |
| `batch_size` | `query_range_windowing.go` | scalar | none |
| `batch_start` | `query_range_windowing.go` | scalar | none |
| `before` | `delete_tombstones.go` | scalar | none |
| `boundary` | `proxy.go` | scalar | none |
| `budget_bytes` | `cache_handover.go` | scalar | none |
| `buffered_bytes` | `peer_push_buffer.go` | scalar | none |
| `buffered_entries` | `peer_push_buffer.go` | scalar | none |
| `bytes` | `answer_stream.go`, `label_index.go`, `patterns_persistence.go` | scalar | none |
| `bytes_per_second` | `peer_bulk_governor.go` | scalar | none |
| `bytes_read` | `backend_response_guard.go`, `metadata_inventory.go`, `series_union.go` | scalar | none |
| `cache.result` | `query_translation.go`, `slow_query_log.go` | scalar | none |
| `cache_key` | `cache_keys.go`, `label_metadata.go`, `volume.go` | scalar | none |
| `cache_tier` | `cache_keys.go` | scalar | none |
| `candidate_count` | `label_handlers.go` | scalar | none |
| `capability.digest` | `backend_capabilities.go` | scalar | none |
| `capability.epoch` | `backend_capabilities.go` | scalar | none |
| `capability.gates_off` | `backend_capabilities.go` | list | none |
| `capability.gates_on` | `backend_capabilities.go` | list | none |
| `capability.release.new` | `backend_capabilities.go` | scalar | none |
| `capability.release.old` | `backend_capabilities.go` | scalar | none |
| `capability.release.raw` | `backend_capabilities.go` | scalar | none |
| `client` | `delete_api.go` | scalar | unverified |
| `client.address` | `query_translation.go` | scalar | follows |
| `client.surface` | `query_caller.go` | scalar | none |
| `code` | `http_utils.go`, `tenant_header.go` | scalar | unverified |
| `complete` | `cache_handover.go` | scalar | none |
| `component` | `patterns_persistence.go` | scalar | none |
| `concurrency` | `cache_handover.go` | scalar | none |
| `construct` | `lowering_shadow.go`, `lowering_shadow_evaluated.go` | scalar | none |
| `decision` | `cold_dispatch.go` | scalar | none |
| `decoded_bytes` | `backend_read_observation.go` | scalar | none |
| `disk_entries` | `cache_handover.go` | scalar | none |
| `disk_writes` | `cache_handover.go` | scalar | none |
| `dropped` | `peer_push_buffer.go` | scalar | none |
| `duplicates_removed` | `patterns_persistence.go` | scalar | none |
| `duration` | `plain_stream_labels.go` | scalar | unverified |
| `duration_ms` | `cache_handover.go`, `disk.go`, `label_index.go`, `patterns_persistence.go` | scalar | none |
| `elapsed` | `backend_response_guard.go` | scalar | unverified |
| `elapsed_seconds` | `backend_read_observation.go` | scalar | none |
| `end` | `delete_api.go` | scalar | unverified |
| `end_ns` | `patterns.go` | scalar | none |
| `endpoint` | `cache_keys.go`, `multitenant.go`, `volume.go` | scalar | none |
| `enduser.id` | `query_caller.go` | scalar | partial: OTel enduser.id is deprecated for user.id |
| `enduser.name` | `query_caller.go` | scalar | partial: OTel enduser.* is deprecated for user.* |
| `enduser.source` | `query_caller.go` | scalar | none: no standard |
| `entries` | `cache_handover.go`, `disk.go`, `patterns_persistence.go` | scalar | none |
| `entries_applied` | `patterns_persistence.go` | scalar | none |
| `entries_updated` | `patterns_persistence.go` | scalar | none |
| `eof_observed` | `backend_read_observation.go` | scalar | none |
| `err` | `label_metadata.go` | scalar | unverified |
| `error` | `backend.go`, `backend_capabilities.go`, `backend_response_guard.go`, `backend_retry.go`, `cache_handover.go`, `cache_keys.go`, `disk.go`, `disk_batch.go`, `disk_handover.go`, `disk_restore.go`, `disk_restore_readahead.go`, `http_utils.go`, `label_handlers.go`, `label_index.go`, `label_metadata.go`, `metadata_inventory.go`, `metadata_inventory_warm.go`, `patterns.go`, `patterns_owner.go`, `patterns_persistence.go`, `peer.go`, `plain_stream_labels.go`, `query_range_windowing.go`, `stream_processing.go`, `tail.go`, `tail_retry.go`, `tenant_header.go`, `volume.go`, `warmer.go` | scalar | partial: OTel names it exception.message |
| `error.message` | `backend.go` | scalar | partial: OTel names it exception.message |
| `error.type` | `backend.go` | scalar | follows |
| `estimate_assumes_disk_bytes_per_second` | `cache_handover.go` | scalar | none |
| `estimated_duration_ms` | `cache_handover.go` | scalar | none |
| `event.duration` | `backend.go`, `query_translation.go`, `slow_query_log.go` | scalar | partial: no standard duration key for a log record; unit is ns |
| `expired` | `delete_tombstones.go` | scalar | none |
| `fallback` | `tail.go` | scalar | none |
| `field` | `cache_keys.go` | scalar | unverified |
| `fix` | `middleware.go` | scalar | none |
| `flag` | `backend.go` | scalar | none |
| `flow.cache.by_tier` | `query_flow.go` | map | none |
| `flow.cache.bytes` | `query_flow.go` | scalar | none |
| `flow.cache.hits` | `query_flow.go` | scalar | none |
| `flow.cache.lookups` | `query_flow.go` | scalar | none |
| `flow.cache.misses` | `query_flow.go` | scalar | none |
| `flow.cache.ms` | `query_flow.go` | scalar | none |
| `flow.cache.stale` | `query_flow.go` | scalar | none |
| `flow.inventory.buckets_cached` | `query_flow.go` | scalar | none |
| `flow.inventory.buckets_revalidated` | `query_flow.go` | scalar | none |
| `flow.inventory.buckets_scanned` | `query_flow.go` | scalar | none |
| `flow.inventory.edges` | `query_flow.go` | scalar | none |
| `flow.inventory.listings` | `query_flow.go` | scalar | none |
| `flow.inventory.memory` | `query_flow.go` | scalar | none |
| `flow.inventory.slowest_count_ms` | `query_flow.go` | scalar | none |
| `flow.inventory.slowest_edge_ms` | `query_flow.go` | scalar | none |
| `flow.inventory.slowest_scan_ms` | `query_flow.go` | scalar | none |
| `flow.inventory.slowest_slot_wait_ms` | `query_flow.go` | scalar | none |
| `flow.parse.count` | `query_flow.go` | scalar | none |
| `flow.parse.ms` | `query_flow.go` | scalar | none |
| `flow.proxy.ms` | `query_flow.go` | scalar | none |
| `flow.reuse.recorded` | `query_translation.go` | scalar | none |
| `flow.reuse.unknown` | `query_translation.go` | scalar | none |
| `flow.served` | `query_translation.go` | scalar | none |
| `flow.shared.wait_ms` | `query_flow.go` | scalar | none |
| `flow.translate.count` | `query_flow.go` | scalar | none |
| `flow.translate.ms` | `query_flow.go` | scalar | none |
| `flow.vl.bytes` | `query_flow.go` | scalar | none |
| `flow.vl.calls` | `query_flow.go` | scalar | none |
| `flow.vl.ms` | `query_flow.go` | scalar | none |
| `flow.vl.rows` | `query_translation.go`, `slow_query_log.go` | scalar | none |
| `gate` | `backend_capabilities.go` | scalar | none |
| `gates` | `backend_version_source.go` | list | none |
| `grafana.client.source_tag` | `query_caller.go` | scalar | none |
| `grafana.client.surface` | `query_caller.go` | scalar | none |
| `grafana.datasource.profile` | `query_translation.go` | scalar | none |
| `grafana.datasource.version` | `query_caller.go` | scalar | none |
| `grafana.drilldown.profile` | `query_translation.go` | scalar | none |
| `grafana.drilldown.version` | `query_caller.go` | scalar | none |
| `grafana.query_tags` | `query_caller.go` | scalar | none |
| `grafana.runtime.family` | `query_translation.go` | scalar | none |
| `grafana.version` | `query_translation.go` | scalar | none |
| `held` | `delete_tombstones.go` | scalar | none |
| `http.parent_route` | `backend.go`, `slow_query_log.go` | scalar | none: no standard |
| `http.request.method` | `backend.go`, `query_translation.go` | scalar | follows |
| `http.response.status_code` | `backend.go`, `backend_retry.go`, `query_translation.go`, `slow_query_log.go` | scalar | follows |
| `http.route` | `backend.go`, `query_translation.go`, `slow_query_log.go` | scalar | follows |
| `interval` | `patterns_persistence.go` | scalar | none |
| `label` | `label_handlers.go`, `label_metadata.go` | scalar | unverified |
| `limit` | `backend_response_guard.go`, `metadata_inventory.go`, `series_union.go` | scalar | none |
| `limit_flag` | `backend_response_guard.go`, `metadata_inventory.go`, `series_union.go` | scalar | none |
| `logql` | `lowering_shadow.go`, `lowering_shadow_evaluated.go`, `proxy.go`, `tail.go` | scalar | none |
| `logsql` | `proxy.go`, `tail.go` | scalar | none |
| `loki.api.system` | `backend.go`, `query_translation.go`, `slow_query_log.go` | scalar | none |
| `loki.parent_request.type` | `backend.go` | scalar | none |
| `loki.query` | `query_translation.go`, `slow_query_log.go` | scalar | none |
| `loki.request.type` | `backend.go`, `query_translation.go`, `slow_query_log.go` | scalar | none |
| `loki.tenant.id` | `backend.go`, `query_translation.go`, `slow_query_log.go` | scalar | none |
| `lowering` | `lowering_shadow.go` | scalar | none |
| `lowering_levels` | `lowering_shadow_evaluated.go` | scalar | none |
| `lowering_operand` | `lowering_shadow_evaluated.go` | scalar | none |
| `max_attempts` | `query_range_windowing.go` | scalar | none |
| `max_bytes` | `peer_push_buffer.go` | scalar | none |
| `max_bytes_flag` | `peer_push_buffer.go` | scalar | none |
| `max_entries` | `peer_push_buffer.go` | scalar | none |
| `max_entries_flag` | `peer_push_buffer.go` | scalar | none |
| `memory_bytes` | `cache_handover.go` | scalar | none |
| `memory_entries` | `cache_handover.go` | scalar | none |
| `method` | `backend.go` | scalar | partial: OTel names it http.request.method |
| `minimum_supported_version` | `backend.go`, `backend_capabilities.go` | scalar | none |
| `name` | `stream_processing.go` | scalar | unverified |
| `native` | `tail.go` | scalar | none |
| `network.peer.address` | `query_translation.go` | scalar | follows |
| `next_batch_size` | `query_range_windowing.go` | scalar | none |
| `note` | `backend.go`, `backend_capabilities.go` | scalar | none |
| `org_id` | `middleware.go` | scalar | unverified |
| `outcome` | `backend_read_observation.go`, `backend_response_guard.go`, `cache_handover.go` | scalar | none |
| `params` | `backend.go` | scalar | none |
| `path` | `backend_retry.go`, `label_index.go`, `patterns_persistence.go` | scalar | unverified |
| `patterns` | `patterns_persistence.go` | scalar | none |
| `patterns_applied` | `patterns_persistence.go` | scalar | none |
| `patterns_updated` | `patterns_persistence.go` | scalar | none |
| `peer` | `label_index.go`, `patterns_owner.go`, `patterns_persistence.go`, `peer_push_buffer.go` | scalar | unverified |
| `peers` | `cache_handover.go`, `label_index.go`, `patterns_persistence.go`, `peer.go` | scalar | unverified |
| `planned_disk_bytes` | `cache_handover.go` | scalar | none |
| `planned_entries` | `cache_handover.go` | scalar | none |
| `pressure` | `peer_bulk_governor.go` | scalar | none |
| `previous` | `peer_bulk_governor.go` | scalar | none |
| `probe_says` | `backend_capabilities.go` | scalar | none |
| `profile` | `lowering_shadow.go` | scalar | none |
| `proxy.background` | `backend.go`, `slow_query_log.go` | scalar | none |
| `proxy.direction` | `backend.go`, `query_translation.go`, `slow_query_log.go` | scalar | none |
| `proxy.duration_ms` | `query_translation.go` | scalar | none |
| `proxy.operation_duration_ms_by_type` | `query_translation.go` | map | none |
| `proxy.operation_duration_types` | `query_translation.go` | scalar | none |
| `proxy.operation_types` | `query_translation.go` | scalar | none |
| `proxy.operations_by_type` | `query_translation.go` | map | A timed-out pattern owner records `patterns_fallback:timeout` alongside `patterns_owner:peer_failed` when the request can still run locally. A complete answer from the owner records `patterns_owner:forwarded`. |
| `proxy.overhead_ms` | `query_translation.go` | scalar | none |
| `proxy.steps` | `slow_query_log.go` | list of maps | none |
| `proxy.steps_dropped` | `slow_query_log.go` | scalar | none |
| `loki_vl_proxy.ast_depth` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.ast_nodes` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.cold_attempts` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.cold_elapsed_ms` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.cold_errors` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.cold_reported_ms` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.cold_response_bytes` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.primary_attempts` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.primary_elapsed_ms` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.primary_errors` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.primary_reported_ms` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.primary_response_bytes` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.query_function` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.query_functions` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.query_start_age_ms` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.query_step_ms` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.query_window_ms` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.range_function` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.read_path` | `query_visibility.go` | scalar | none |
| `loki_vl_proxy.selector_range_ms` | `query_visibility.go` | scalar | none |
| `query` | `cold_dispatch.go`, `delete_api.go`, `warmer.go` | scalar | none |
| `ranked` | `cache_handover.go` | scalar | none |
| `read_span_seconds` | `backend_read_observation.go` | scalar | none |
| `readahead_bytes` | `disk.go` | scalar | none |
| `readahead_stopped_early` | `disk.go` | scalar | none |
| `reason` | `backend.go`, `backend_version_source.go`, `label_index.go`, `middleware.go`, `patterns_persistence.go` | scalar | unverified |
| `record_bytes` | `disk.go` | scalar | none |
| `release` | `backend_capabilities.go` | scalar | none |
| `remaining_windows` | `query_range_windowing.go` | scalar | none |
| `replayed` | `peer_push_buffer.go` | scalar | none |
| `requests` | `trace_otlp.go` | Request groups affected by a dropped or incomplete export, including all groups in a partially rejected batch | none |
| `retired` | `delete_tombstones.go` | scalar | none |
| `retry_in` | `label_metadata.go` | scalar | none |
| `route_levels` | `lowering_shadow_evaluated.go` | scalar | none |
| `route_operand` | `lowering_shadow_evaluated.go` | scalar | none |
| `saved_at` | `label_index.go`, `patterns_persistence.go` | scalar | none |
| `self` | `peer.go` | scalar | none |
| `series` | `answer_stream.go` | scalar | none |
| `server.address` | `backend.go` | scalar | follows |
| `server.port` | `backend.go` | scalar | follows |
| `service_name.derivation` | `backend_capabilities.go` | scalar | none |
| `skipped` | `cache_handover.go` | scalar | none |
| `slow.threshold_ms` | `slow_query_log.go` | scalar | none |
| `source` | `cache_handover.go`, `patterns_persistence.go` | scalar | unverified |
| `span_windows` | `query_range_windowing.go` | scalar | none |
| `stale_for` | `cache_keys.go` | scalar | none |
| `start` | `delete_api.go` | scalar | unverified |
| `start_ns` | `patterns.go` | scalar | none |
| `state` | `peer_bulk_governor.go` | scalar | unverified |
| `states` | `label_index.go` | scalar | unverified |
| `status` | `multitenant.go`, `query_range_windowing.go` | scalar | unverified |
| `task_id` | `delete_api.go`, `delete_tombstones.go` | scalar | none |
| `tenant` | `delete_api.go`, `delete_tombstones.go`, `multitenant.go` | scalar | unverified |
| `timeout` | `label_index.go`, `patterns_persistence.go` | scalar | unverified |
| `timeout_arg` | `backend_response_guard.go` | scalar | none |
| `timeout_ms` | `cache_handover.go` | scalar | none |
| `took` | `peer_push_buffer.go` | scalar | none |
| `translator` | `lowering_shadow.go` | scalar | none |
| `upstream.call_types` | `query_translation.go` | scalar | none |
| `upstream.calls` | `query_translation.go`, `slow_query_log.go` | scalar | none |
| `upstream.calls_by_type` | `query_translation.go` | map | none |
| `upstream.duration_ms` | `query_translation.go`, `slow_query_log.go` | scalar | none |
| `upstream.duration_ms_by_type` | `query_translation.go` | map | none |
| `upstream.duration_types` | `query_translation.go` | scalar | none |
| `upstream.error` | `query_translation.go` | scalar | none |
| `upstream.status_code` | `query_translation.go` | scalar | none |
| `upstream_error` | `answer_stream.go`, `backend_retry.go`, `http_utils.go`, `stream_processing.go` | scalar | none |
| `url` | `backend.go` | scalar | partial: OTel names it url.full |
| `url.path` | `backend.go`, `query_translation.go` | scalar | follows |
| `user_agent.original` | `query_translation.go` | scalar | follows |
| `values` | `label_index.go` | scalar | unverified |
| `version` | `patterns_persistence.go` | scalar | none |
| `vl.account_id` | `query_caller.go` | scalar | none |
| `vl.body_bytes` | `slow_query_log.go` | scalar | none |
| `vl.body_outcome` | `slow_query_log.go` | scalar | none |
| `vl.project_id` | `query_caller.go` | scalar | none |
| `vl.query` | `slow_query_log.go` | scalar | none |
| `vl.tenant_label` | `query_caller.go` | scalar | none |
| `vl.window` | `slow_query_log.go` | scalar | none |
| `wait` | `backend_retry.go`, `tail.go`, `tail_retry.go` | scalar | unverified |
| `window` | `label_metadata.go` | scalar | unverified |
| `window_count` | `query_range_windowing.go` | scalar | none |
| `window_index` | `query_range_windowing.go` | scalar | none |
| `without` | `proxy.go` | scalar | none |
| `wrote_disk` | `label_index.go`, `patterns_persistence.go` | scalar | none |

The keys that hold a map or a list (`proxy.steps`, the `*_by_type` maps, `flow.cache.by_tier`, `gates`,
`capability.gates_on`, `capability.gates_off`) exist before this rule. They stay as they are. A new key is flat and
scalar.

## Field schema (`-log-field-schema`)

The flag `-log-field-schema` adds keys beside the existing ones. It never renames, removes or retypes a key in the
default mode.

| Value | Output | Default |
|---|---|---|
| `legacy` | Exactly the output of earlier releases. No handler is installed and nothing is generated. | yes |
| `both` | The existing keys and, beside them, the keys of the table below. | no |
| `otel` | Experimental. As `both`, and an old key that has a companion with the same information is left out. A key without a companion stays, for example `proxy.steps`. The set can change in a later release. | no |

The new keys follow these rules. A name follows the OpenTelemetry semantic conventions where one exists. Where none
exists the name starts with `loki_vl_proxy.` and uses snake_case inside. A key is flat and its value is a string, a
number or a boolean. A duration is a float in milliseconds, and the key name ends in `_ms`. A string is at most 256
bytes (`exception.message` at most 1024). An empty value is left out. The set is the operational set: it covers why a
request failed, how long it took, proxy against backend, the flow of a request and the slow-line details. It does
not copy every key.

| Key | Written on | Value | OTel convention |
|---|---|---|---|
| `event.name` | a line whose body is an identifier (`request`, `slow_request`, `upstream_request`, `backend_body_read`, `request_digest`) | the body | partial: the registry moved `event.name` to the top-level EventName field of the data model |
| `error.type` | `request` and `slow_request` of a failed request (status 400 or more) | `canceled` (499), `timeout` (504), `upstream_error`, or the status code as text | follows |
| `exception.message` | `upstream_request` of a failed call | a copy of the redacted `error.message`, at most 1024 bytes in all, cut on a rune boundary and ending with `...` when cut. Written only in `both` and `otel`. `error.message` itself is not changed in any mode | follows |
| `trace_id` | a request with a valid W3C `traceparent` or locally enabled trace context | the trace id, 32 hex digits | follows: the data model's TraceId, as a flat key |
| `span_id` | as `trace_id` | the active span ID when tracing is enabled, otherwise the caller's span ID, 16 hex digits | follows: the data model's SpanId, as a flat key |
| `loki_vl_proxy.request_id` | every line that belongs to a client request, with the request's context | 16 hex digits, new for each client request | none: no standard. It is for the logs only. The proxy does not send it to VictoriaLogs, does not use it in a cache key and does not make it a metric label |
| `loki_vl_proxy.duration_ms` | `request`, `upstream_request`, `slow_request`, `slow_upstream_request` | `event.duration` in milliseconds | none |
| `loki_vl_proxy.upstream.status_code` | `request` | companion of `upstream.status_code` | none |
| `loki_vl_proxy.upstream.calls` | `request`, `slow_request` | companion of `upstream.calls` | none |
| `loki_vl_proxy.upstream.duration_ms` | `request`, `slow_request` | companion of `upstream.duration_ms` | none |
| `loki_vl_proxy.cache.result` | `request`, `slow_request` | companion of `cache.result` | none |
| `loki_vl_proxy.request.type` | `request`, `slow_request`, `upstream_request` | companion of `loki.request.type` | none |
| `loki_vl_proxy.overhead_ms` | `request` | companion of `proxy.overhead_ms` | none |
| `loki_vl_proxy.flow.vl.calls` | `request`, `slow_request` | companion of `flow.vl.calls` | none |
| `loki_vl_proxy.flow.vl.duration_ms` | `request`, `slow_request` | companion of `flow.vl.ms` | none |
| `loki_vl_proxy.flow.vl.bytes` | `request`, `slow_request` | companion of `flow.vl.bytes` | none |
| `loki_vl_proxy.flow.proxy.duration_ms` | `request`, `slow_request` | companion of `flow.proxy.ms` | none |
| `loki_vl_proxy.flow.served` | `request` | companion of `flow.served` | none |
| `loki_vl_proxy.slow.threshold_ms` | `slow_request`, `slow_upstream_request` | companion of `slow.threshold_ms` | none |
| `loki_vl_proxy.steps.count` | `slow_request` | the number of steps in `proxy.steps` | none |
| `loki_vl_proxy.steps.slowest_ms` | `slow_request` | the duration of the slowest step | none |
| `loki_vl_proxy.steps.slowest_kind` | `slow_request` | the kind of the slowest step (`upstream`, `operation`, `rewrite`, `cache`) | none |
| `loki_vl_proxy.backend.window` | `slow_upstream_request`, a slow failed background `upstream_request` | companion of `vl.window` | none |
| `loki_vl_proxy.backend.body_bytes` | as `loki_vl_proxy.backend.window` | companion of `vl.body_bytes` | none |
| `loki_vl_proxy.backend.body_outcome` | as `loki_vl_proxy.backend.window` | companion of `vl.body_outcome` | none |
| `loki_vl_proxy.background` | `upstream_request`, `slow_upstream_request` of a background call | companion of `proxy.background` | none |

Lines written without a request context (a start-up line, or a line of work that no request started) carry no
request id. A `request error` line of a client request carries the id, because it is written with the request's
context. A refusal that the proxy writes before a request reaches the request logger carries none. With tracing disabled the proxy only reads the caller's `traceparent`.

When [request tracing](observability.md#request-traces-and-log-correlation)
is configured, all log schemas add `trace.id` (32 hexadecimal digits),
`span.id` (16 hexadecimal digits) and `trace.sampled` (boolean) to lines
carrying the active trace context. A valid incoming W3C parent supplies
the trace ID. Its span ID is the parent of the proxy's new server span.
Without a valid parent the proxy starts a new trace. Join logs across services
by `trace.id`. Use both fields to isolate one operation. For example, the
request and an upstream call share the trace ID and have different span IDs.
The `both` and `otel` schemas also emit `trace_id` and `span_id` with the same
values. Tracing starts at the request logger, after admission and tenant
checks. Sampled requests bypass adaptive request log sampling. Severity
thresholds and compact upstream logging still apply.
Keep these as structured log fields. The trace exporter omits the query,
caller identity, headers and raw request URL.

The `both` and `otel` modes add keys to every line, so a line grows. The size depends on the line: a real line with a
user, a Grafana source and a long query is larger than a test line, so the share is smaller. The `legacy` mode costs
nothing. `BenchmarkRequestLogger` in `internal/proxy` reports the bytes of a written line as `line-bytes` for each
mode.

The schema adds no second severity key: every line already has a severity object (text and number). A key with no
OpenTelemetry convention starts with `loki_vl_proxy.` and uses snake_case inside.

## Log body format (`-log-body-format`)

The flag `-log-body-format` sets what the body of a client request, upstream call and error line says. It does not
change the JSON keys of the line: the body is the only difference, and the flag is independent of
`-log-field-schema`. `logfmt` is for consumers that parse logfmt at query time.

| Value | Body | Default |
|---|---|---|
| `event` | The event name, for example `request`. Exactly the body of earlier releases. | yes |
| `logfmt` | The event name, then the operational keys as logfmt `key=value` pairs: `request http.route=/loki/api/v1/query_range http.response.status_code=500 error.type=500 loki_vl_proxy.duration_ms=41.200 loki_vl_proxy.request_id=3f9a0c7e12b4d856`. The event name comes first, so a filter that anchors on it (`^request `) still matches. | no |

The lines that change are `request`, `slow_request`, `slow_upstream_request`, `upstream_request`,
`backend_body_read` and `request error`. The other lines keep their body.

The pairs follow the same redaction rule as the JSON keys: no query text, no client address, no user agent, no
end-user id, no tenant and no credential. One exception: with `-debug-log-raw-queries` the `exception.message` pair
of a failed call can hold the start of the request URL, because `error.message` holds it then. A value is quoted and escaped when it holds a space, a quote, `=` or a
backslash, and its control characters are removed. A value is cut to 160 bytes on a rune boundary, with `...` at
the end. The whole body is at most 1 KiB. A body that is still too large drops its last pairs and ends with
`loki_vl_proxy.truncated=true`. The three caps (1 KiB for the body, 160 bytes for a value, 1 KiB for
`exception.message`) bound the size of the output. They are not bounds on work.

With `-log-body-format=logfmt` and `-log-field-schema=legacy` the body is no longer the event name, and the line has
no `event.name` key. A consumer that matches the body exactly then loses the line. Combine `logfmt` with
`-log-field-schema=both`, so that `event.name` stays on the line.

| Key | Written on | Value | OTel convention |
|---|---|---|---|
| `loki_vl_proxy.limit` | the `logfmt` body of a line about a limit | the flag name of the limit that was hit (`limit_flag`) | none |
| `loki_vl_proxy.truncated` | a `logfmt` body that was cut | `true` | none |

The other keys of a `logfmt` body are keys that exist already: `http.request.method`, `http.route`, `url.path`
(for `backend_body_read`), `http.response.status_code`, `error.type`, `exception.message`, `loki_vl_proxy.duration_ms`,
`loki_vl_proxy.upstream.calls`, `loki_vl_proxy.cache.result`, `loki_vl_proxy.flow.served`,
`loki_vl_proxy.flow.vl.calls`, `loki_vl_proxy.flow.vl.duration_ms`, `loki_vl_proxy.backend.body_outcome`,
`loki_vl_proxy.background` and `loki_vl_proxy.request_id`. A body carries the request id (the same id as the JSON
key) whenever the mode is not `event`, even with `-log-field-schema=legacy`.

The `logfmt` body is bounded to 1 KiB. `BenchmarkRequestLogger` in `internal/proxy` reports the bytes of a written
line as `line-bytes` for each mode. Run `go test -run '^$' -bench RequestLogger ./internal/proxy` to read the size on
your build. The `event` mode costs nothing.

## Find a failed request

1. A request that fails writes a `request` line with `http.response.status_code` of 400 or more. A 4xx is `WARN`
   and a 5xx is `ERROR`. In quiet mode every failed request is logged. In busy mode the first of each status code is
   logged and the digest counts the rest (`requests.errors` and `errors.<code>` in `request_digest`).
2. Read `loki.request.type`, `http.route` and `loki.tenant.id` to see what failed and for whom.
   Read `upstream.calls`, `upstream.status_code` and `upstream.error` to see whether VictoriaLogs failed.
3. Read the `upstream_request` lines of the same time with `http.response.status_code` of 400 or more.
   Their `error.type` and `error.message` name the failure. A line with `proxy.background=true` is not part of a
   client request: it is a refresh or a probe (on `upstream_request` with `-log-compact` or a schema other than
   `legacy`).
   With `-log-field-schema=both` every line of the request carries the same `loki_vl_proxy.request_id`, and
   `trace_id` when the caller sent a `traceparent` header, so the lines join on one key.
4. For a slow request read the `slow_request` line: `proxy.steps` lists every VictoriaLogs call with its LogsQL,
   window, status and time, and `flow.vl.ms` against `flow.proxy.ms` says where the time went.
5. Without a stored JSON key you can still read the facts at query time, see "Find a failed request at query time"
   below.
6. The metrics give the rates: `loki_vl_proxy_requests_total`, `loki_vl_proxy_client_errors_total`,
   `loki_vl_proxy_upstream_requests_total`, `loki_vl_proxy_slow_requests_total`,
   `loki_vl_proxy_plan_defects_total`, `loki_vl_proxy_limit_hits_total` and `loki_vl_proxy_circuit_breaker_state`.

## Find a failed request at query time

With `-log-body-format=logfmt` the body holds the facts as logfmt pairs, so a consumer that parses logfmt at query
time reads them from the body. The keys are parsed at query time, so narrow the query by stream and time first, then
parse: parsing is the costly step.

LogsQL (the body is the `_msg` field):

```
_stream:{app="loki-vl-proxy"} _time:15m _msg:~"^request " | unpack_logfmt | filter "http.response.status_code":=500
```

LogQL (Loki replaces a dot in a label name with `_`):

```
{app="loki-vl-proxy"} |~ "^request " | logfmt | http_response_status_code="500"
```

On a terminal, from the container log (one JSON object per line; the body is the field `body`):

```
kubectl logs <pod> | jq -r 'select(.body | startswith("request ")) | .body' | grep 'http.response.status_code=500'
```

Join the lines of one request on `loki_vl_proxy.request_id`.

## Rules for a change to logs

The rules are in [AGENTS.md](https://github.com/ReliablyObserve/Loki-VL-proxy/blob/main/AGENTS.md) under "Logging
rules". In short:

1. A default line keeps its body, its keys, their meaning, unit and type, and its level. Additive changes are
   always allowed. A change that removes, merges, limits or re-levels a line is opt-in through a flag, unless no
   consumer depends on the old output, and it keeps a way to restore the old output.
2. Names and types follow the OpenTelemetry semantic conventions and the logs data model. Where no standard
   exists, a line uses the plainest shape: one JSON object per line, flat keys, scalar values, stable snake_case
   names, one unit for each kind of value, a short human message, bounded values.
3. A line carries no query text, no client address and no credential by default. A query is its hash and length.
   The listed exceptions (`request`, the slow lines, the DELETE audit line) exist before this rule.
4. Every key is in the key index above and every line body is in the table above.
5. A new limit or error class has a log key and a metric. See `internal/config/limits.go`.
6. A change to logs includes the table update, a test, a CHANGELOG entry and the proof that the default output
   does not change (or the flag that restores it).

## Migration note

Nothing changes by default. To write fewer lines, set `-log-compact=true`. To add the standard and prefixed keys
beside the old ones, set `-log-field-schema=both`. Move queries and dashboards to the new keys while both sets are
present. `-log-field-schema=otel` is experimental and can change. To put the operational keys in the body as logfmt
pairs, set `-log-body-format=logfmt`. If you find slow requests with the body
`slow_request`, that still works: with the flag the `slow_request` line is the one line of a slow request that
succeeds, and it now holds the `request` keys too (`url.path`, `http.request.method`, `client.address`,
`user_agent.original`, `flow.served`). If you count requests by the body `request`, a slow request that succeeds is
not in that count with the flag on. Count it with `slow_request` or use the metrics, which do not change.
