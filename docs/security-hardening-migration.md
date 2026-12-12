---
sidebar_label: Security hardening migration
description: Compatibility and rollout notes for security review fixes.
---

# Security hardening migration

These changes preserve the documented Loki query response contracts. Security
policy corrections can still affect deployments that depended on previously
accepted unsafe behavior; assess the relevant configuration before rollout.

## Tenant wildcard policy and tail input

- `tenant.allow-global=false` now rejects an **unmapped** `X-Scope-OrgID: *`
  in label-routing mode as well as native tenant mode. An explicit tenant-map
  entry still takes precedence. Deliberately shared/global access must be
  enabled explicitly; requiring a tenant header does not authenticate its value.
- Default aliases (`0`, `fake`, `default`) retain their existing single-tenant
  behavior outside label-routing mode. With `-tenant-label` set, the aliases and
  an absent or empty `X-Scope-OrgID` are refused with `403` like `*`, unless
  `-tenant.allow-global=true`. A tenant-map entry for an alias still admits it;
  no map entry admits an empty org.
  Wildcards in a multi-tenant header remain invalid.
- Tail accepts at most 4 KiB per client application message, including fragmented
  messages, and closes larger messages with WebSocket code 1009. This limit is
  **not** a limit on log frames sent to Grafana. Ping, pong, close, and small
  legacy client messages remain supported. Loki's tail API describes a stream
  of server log results; Explore does not need large client data messages.
- The dedicated security lane now selects every hardening, tenant-scoping, and
  tail-hardening test. A selection inventory test fails if any is omitted.

Upstream contracts: [Loki HTTP API](https://grafana.com/docs/loki/latest/reference/loki-http-api/)
and [Gorilla message read limit](https://pkg.go.dev/github.com/gorilla/websocket#Conn.SetReadLimit).

## Tenant scope across caches and backends

Hot/cold merge workers consume their responses before waiting for each other,
so a shared backend concurrency limit of one remains usable. Successful hot
and forward-cold responses are buffered up to 64 MiB each; overflow or read
failure returns an error. Backend permits remain held until each response is
consumed or closed.

Tenant routing is snapshotted at admission and retained for child queries and
background work. Cache and coalescer identities now include the resolved tenant
mapping, backend identity, configured field mappings, and forwarded identity.
Trusted identity headers use the same forwarding policy for dispatch, caching,
and background snapshots. Label-value indexes are also scoped by this identity.

This deliberately invalidates old response, window, pattern, and metadata cache
keys, including persisted and peer entries. Expect a temporary increase in
backend reads while caches warm. Old entries may occupy storage until expiry or
reclamation; they are not accepted into the new namespace. Mixed-version fleets
cannot share these entries, and old replicas retain the old security behavior.
The configuration namespace is computed at startup/reload instead of hashing
configuration on every read. Any tenant-map change invalidates the namespace
for all tenants; already admitted requests retain their original namespace.

Label tenancy now uses VictoriaLogs' `extra_stream_filters` parameter instead of
appending text after query pipelines. The configured tenant field must be a
**stream field**, preserving the original stream-selector contract. Request
parameters cannot override the internally generated constraint. See the
[upstream extra-filter contract](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters).

Cold query dispatch now sends the resolved AccountID/ProjectID plus the external
X-Scope-OrgID. It carries the stream constraint in label mode. It does not copy
hot-backend service credentials to the cold host. A shared cold deployment that
previously relied on unscoped default data will now receive correctly scoped
requests and may show less data; verify its ingest tenant matches query routing.
The existing hot-backend `forward-tenant-header` precedence is preserved.

The fallback field batcher and active Drilldown burst coalescer retain request
identity when decoupling their cancellation lifetime, and cannot combine work
from different authorization scopes. This does not change which Drilldown path
is selected or remove progressive metadata/window caching.

## Exact response cache keys

Final query responses now vary by exact time bounds, step, limit, direction,
interval, and negotiated tuple/Grafana profile. Moving a time range inside a
five-minute bucket can now trigger a new final-response lookup instead of
returning another range's logs or evaluation grid. Metadata's progressive policy
and aligned-window reuse remain available. This corrects Loki semantics but can
increase backend work for drifting historical metric windows; size and observe
the rollout using actual backend-call counts. Tier0 entries use a new version.

The delayed cold-miss benchmark disables caches/coalescing and asserts both
successful content and one upstream call per timed operation. Its numbers are
not comparable to older runs that mostly measured primary-cache hits.

## Execution and storage limits

- `max-concurrent` now also bounds actual hot/cold/alerting backend operations,
  including fanout, until their response bodies are consumed or closed. Waiting
  children respect cancellation. The existing outer HTTP admission limit remains
  separate; zero still means unlimited. Native tail streams retain their
  dedicated streaming client, and readiness/peer control requests remain separate.
- `line_format` permits 64 KiB output per line and 16 MiB per response, with
  bounded intermediate formatting, input, template depth and execution work.
  The template functions that Loki accepts (`repeat`, `indent`, `alignLeft`,
  `regexReplaceAll`, `b64enc`, `date` and the others) are bounded through the
  limit resolver: `-template-function-max-bytes` for the value of one call and
  `-template-regexp-max-work` for the regular-expression work (RE2) of one run,
  charged before a scan starts. Exceeding these limits returns HTTP 400. Normal printf, control flow, string
  operations and both quoted/backtick template literals remain supported.
- Raw metric evaluation (v1.68.0), including bare-parser `unwrap` queries,
  rejects scans beyond `-manual-range-metric-row-limit` (default 1,000,000 rows)
  and results beyond `-max-stats-query-series` (default 1000 series), with 64 MiB
  input/output and one million output samples. Overflow returns an error
  (usually HTTP 502) instead of a truncated success. Native `stats_query_range`
  paths keep their existing top-series cap at the same series limit.
- Binary expressions (v1.68.0) allow nesting depth 64 and 1,024 child
  evaluations, sharing 256 MiB of captured child responses, two million decoded
  arrays, one million constructed samples and 64 MiB of label work; each encoded
  result is capped at 64 MiB.
- Coalesced bodies exceeding 256 MiB now return an error instead of being
  silently truncated. Scratch buffers above 1 MiB are not retained in the pool.
- Disk expiry reclamation runs incrementally even with no new writes. This
  restores admission during sliding-window churn. Disk limits still describe
  logical stored content, not a promise that the bbolt file physically shrinks.

These protective limits are intentional behavior changes for unusually large
workloads. Validate representative queries and watch rejection rates before
rollout; do not interpret a rejected query as absence of logs or healthy alerts.

Formatting queries now use the buffered evaluator even when response streaming
is enabled, so errors are reported before partial success is written. Raw log
queries retain streaming. Both legacy and categorized tuples are formatted;
categorized metadata stays attached and its fields are available to templates.
Backtick and escaped-quote literals are decoded correctly before translation.

Range-query `topk`/`bottomk` now select winners independently at each timestamp,
following [Prometheus range semantics](https://prometheus.io/blog/2021/02/18/introducing-the-%40-modifier/).
A range can therefore return more than `k` distinct series as winners change;
each series contains only its winning samples. Dashboards relying on the old
whole-range cap will display additional legitimate series.
Ranking excludes absent windows instead of admitting chart-fill zeros as
candidates. Regular Drilldown chart filling retains its existing time-axis
behavior. Byte-based ranking requests byte sums and presence counts together,
so a real empty log line remains eligible without sorting/scanning raw logs.
Count/rate ranking continues to use pre-aggregated buckets as well.

## Remaining delete API gap

The Loki delete API (`/loki/api/v1/delete`) is registered only with
`-delete-api-enabled=true`, behind its own token; by default the path answers
`404` like Loki with deletion disabled. When registered, a create request
(`POST`/`PUT`) gets Loki's checks and texts and then runs as a VictoriaLogs delete
task (`/delete/run_task`, VictoriaLogs with `-delete.enable`) scoped by the
tenant's `AccountID`/`ProjectID` and a filter of the request's time range and the
rows the same log query reads; a cancel (`DELETE`) stops the tenant's running task.
What remains:

- the list (`GET`) answers Loki's `500`: VictoriaLogs keeps no record of a
  request's LogQL query and range, and forgets a task once it ends (a list
  kept by the proxy fleet is planned follow-up work);
- a query Loki accepts whose rows a VictoriaLogs filter cannot select exactly
  (a parser such as `| json`, a filter on a parsed or derived label, a formatting
  stage) answers Loki's `500`;
- tenant-label routing (`-tenant-label`) answers Loki's `500` for a delete of a
  tenant its label confines (a tenant mapped to its own account is served): a
  VictoriaLogs delete task takes no tenant stream filter;
- Loki processes a request after its cancellation period (24h by default);
  VictoriaLogs runs the task at once, so a cancel stops only what is still running.
  The index routes (`index/volume`, `index/volume_range`, `index/stats`), the
  pattern and detected-label routes carry no tombstone on either side, so they
  count what the storage holds: the proxy's fall as soon as the VictoriaLogs task
  has removed the rows (seconds on a small stream), Loki's when its compactor has
  rewritten the chunks, a day or more later;
- with `-delete-tombstones=false`, answers cached before a delete (response
  cache, extent cache, peer tier) keep serving the deleted rows until they
  expire. With tombstones on (the default with the delete API) the rows of a
  running task are hidden at once on every replica (every replica reads
  `GET /delete/active_tasks` once per `-delete-tombstone-sync-interval`, 1m by
  default; on a VictoriaLogs cluster vlselect fans that read out to every storage
  node) and the tenant's cache
  identity carries its delete generation, so an answer cached before the delete
  is not read again on any replica that knows of the delete (a replica
  unreachable for the whole life of a task and the sync round after it keeps
  serving that tenant's pre-delete answers until they expire: five minutes for
  log and metric answers, an hour for the extent cache, the settled TTLs where
  set; `POST /admin/cache/flush?peers=1` closes it at once; a multi-tenant
  `a|b` answer's identity carries every member's delete scope); the cold tier's
  reads and an index stats flight that started before the delete do not carry
  the tombstones (short windows: a 10s TTL, one flight). Settled answers kept with `-cache-answer-settled-ttl-<class>`
  carry the tenant's key generation, so a delete through the proxy, or a lost
  epoch entry, makes them unreachable, and after a delete the tenant's answers
  are cached as near-now answers for `-cache-answer-settled-delete-quiet-period`
  (1h by default) after it. Run `POST /admin/cache/flush?peers=1` after a
  delete that must take effect at once on every replica and tier with
  tombstones off ([Keeping settled answers longer](configuration.md#keeping-settled-answers-longer));
- a start of ten digits past 2262, which Loki reads as 1702 and so deletes a
  tenant's history back to then, answers Loki's `500` and starts no task: the
  proxy does not mirror that wrap.

See [VictoriaLogs deletion](https://docs.victoriametrics.com/victorialogs/#how-to-delete-logs).
