---
sidebar_label: Drilldown Tuning
description: How to keep Grafana Logs Drilldown fast on a large tenant, a slow or remote VictoriaLogs and a fleet of proxy replicas, setting by setting, with what each one costs VictoriaLogs.
---

# Tuning Logs Drilldown at scale

Grafana Logs Drilldown asks many requests per page, for windows relative to now. The landing page asks for the service
list (`/index/volume`) and then a level chart and log samples for every service it shows. A service page asks for
`/labels`, `/label/{name}/values`, `detected_labels`, `detected_fields`, `/index/stats`, the logs and patterns of the
service. Every visit and every refresh moves the window, so a plain response cache misses each time.

The proxy defaults suit one VictoriaLogs near the proxy. A Drilldown page gets slow when one of these grows:

- **the time of one VictoriaLogs call** (a busy, remote or federated VictoriaLogs): a request that needs several
  calls one after another waits for each of them;
- **the number of calls a request needs** (many hours in the window, many services, high-cardinality labels);
- **the number of requests at once** (many Grafana users, many proxy replicas sharing one VictoriaLogs);
- **caches that start empty** (after a restart, a rollout or a new replica).

This page goes from what you see to the setting that changes it, what that costs VictoriaLogs and what you give up.
Measured examples are in [Real-life scenarios](real-life-scenarios.md); the defaults are in [Settings at a glance](#settings-at-a-glance), checked
against the binary and the Helm chart by the configuration tests, and the full description of each flag is in the
[configuration reference](reference/configuration-reference.md) and the [limits registry](reference/limits-registry.md).

## Measure first

Find where a slow page spends its time before changing anything.

| Question | Where to look |
| --- | --- |
| Which request of the page is slow, and is the time VictoriaLogs' or the proxy's? | The `request` log line: `flow.vl.calls`, `flow.vl.ms`, `flow.cache.*` and `flow.proxy.ms` ([query flow fields](observability.md#query-flow-flow)), or `loki_vl_proxy_request_phase_seconds{phase}` by route |
| How long does one VictoriaLogs call take? | `loki_vl_proxy_backend_duration_seconds{system="vl"}` by route |
| How many VictoriaLogs calls does one request make? | `-debug-vl-calls-header` adds `X-Loki-VL-Backend-Calls` to every answer (for a test, not for production traffic) |
| How are label listings assembled? | `flow.inventory.*` on the `request` line: buckets from the cache, revalidated, scanned, and edges read live; `flow.inventory.slowest_*_ms` is the slowest bucket scan, edge, row count and read-slot wait |
| Do requests wait for a slot? | `loki_vl_proxy_internal_operation_total` and `loki_vl_proxy_internal_operation_duration_seconds` with `operation` `backend_heavy_query_admission`, `backend_metadata_scan_admission` or `metadata_inventory_read_admission` (heavy queries and metadata scans: `admitted`, `skipped`, `rejected`, `canceled`, plus `shed` for a stopped metadata scan, with the wait in the duration; inventory reads: `waited`, `skipped`, `canceled`) |
| Are Drilldown answers served within the answer budget? | `operation="drilldown_answer"` (outcomes `exact`, `stale`, `waited`, `busy`, and `kept_richer` when a read listing less did not replace the kept answer) and `operation="metadata_edge_answer"` (`exact`, `stale`, `waited`); answers served from the last answer carry `X-Proxy-Stale-Response` |
| Which query families repeatedly read VictoriaLogs? | Enable `-server.query-analytics-mode=basic` and compare backend attempts per request with the [cache read paths](observability.md#which-queries-reuse-cache). |
| Who loads VictoriaLogs? | `/debug/queries` with `-server.enable-query-analytics` ([heaviest callers](observability.md#the-heaviest-callers-debugqueries)) and the per-tenant cost metrics |

A request whose `flow.vl.ms` is close to its duration waits for VictoriaLogs; the settings below either make fewer
calls, run them side by side, or answer without waiting for them. A request whose `flow.proxy.ms` dominates is a proxy
problem: report it.

## Symptoms and settings

### Every visit and refresh waits for VictoriaLogs

**What you see.** A page you opened a minute ago takes as long again; `/labels?query=…`, label values,
`detected_labels`, `detected_fields`, `/index/volume` or `/index/stats` take one or more VictoriaLogs call times each.

**Settings.**

- `-drilldown-max-staleness` with `-drilldown-answer-budget`: a Logs Drilldown request
  for labels, label values, detected labels, detected fields, the instant volume or index stats reads VictoriaLogs in
  the background and waits at most the budget. When the read is slower it gets the last answer of the same tenant,
  query, parameters and window length that ends at most the staleness bound earlier, marked
  `X-Proxy-Stale-Response`, and the read completes for the next request. A list request (labels, label values,
  detected labels and fields) of a time range the view has no answer of yet, such as 3h after 15m, gets the last
  answer of the longest shorter range inside its window instead, with Loki's `warnings` field ("still loading, refresh
  to see more"): it lists only part of the window. Only a replica whose recent reads of the endpoint take at least
  half the budget (or that has not read it yet) looks them up. A first visit with no shorter range answered waits. Charts, log
  lines, volume and index stats are not answered this way.
- `-drilldown-max-background-refreshes`: how many of those background reads one replica keeps running;
  one tenant may hold half. A request that finds no room waits for VictoriaLogs.
- `-metadata-max-staleness` with `-metadata-edge-refresh-budget`: the same for
  near-now `/labels` and `/label/{name}/values` asked by any client, and the bound under which `/labels` answers from
  the label inventory in memory without any VictoriaLogs call.

**VictoriaLogs cost.** None added: the background read is the read the request would have made. A busy replica runs
at most `-drilldown-max-background-refreshes` of them.

**Trade-off.** An answer can lag VictoriaLogs by up to the staleness bound, where Loki answers from its index and never
lags; `0` keeps every answer exact. A shorter budget answers faster and stale more often. The Drilldown staleness bound
can be set per tenant through `-tenant-limits` (`drilldown_max_staleness`).

**Measured.** [Logs Drilldown when VictoriaLogs is slow](real-life-scenarios.md#logs-drilldown-when-victorialogs-is-slow).

### Label lists are slow the first time

**What you see.** The service page's labels or a label's values take several VictoriaLogs call times on a window no
one listed recently; the `request` line shows many `flow.inventory.buckets_scanned` and `flow.vl.calls`.

**Settings.**

- `-metadata-inventory-parallelism`: label listings are assembled from UTC-aligned day, hour, 5-minute
  and minute buckets ([label inventory](configuration.md#label-inventory)); this is how many hour and day buckets one
  listing reads at once, and how many its finer buckets start with before the first read of the listing succeeded.
  With slow VictoriaLogs calls the number of rounds, not the number of calls, sets the wait: raising it shortens a
  cold listing.
- `-metadata-inventory-max-concurrent-reads`: the bucket reads in flight per replica over every
  request and tenant. A request waits for a slot within its deadline; background work takes a slot only when one is
  free.
- `-metadata-inventory-prefetch`: after a `/labels` listing, read the hour buckets its next moved
  window needs, so the refresh is answered from memory.

**VictoriaLogs cost.** The same buckets are read either way; parallelism only runs them side by side, so VictoriaLogs
sees more concurrent listing calls per request, up to `-metadata-inventory-max-concurrent-reads` bucket reads per
replica (row counts and unaligned edges take no slot). Short
bucket listings are cheap; the long ones go through the metadata-scan limiter below. Sealed buckets are shared
through the peer cache, so a replica reuses what another already read.

**Trade-off.** More concurrent calls per replica. Size `-metadata-inventory-max-concurrent-reads` × replicas against
what VictoriaLogs serves at once (`-search.maxConcurrentRequests`).

### The first listing of the day, or of a new label, is slow

**What you see.** The first user of a tenant in the morning, or the first one to open `pod`, waits; later users do
not.

**Settings.**

- `-metadata-inventory-warm-horizon`: the keep-warm loop keeps the sealed hour and day buckets of the
  last H warm for every tenant that recently listed labels ([warm horizon](configuration.md#warm-horizon)), so a
  first listing reads only its live pieces.
- `-metadata-inventory-warm-label-values`: also warm the values of each tenant's most requested label
  names. `-metadata-inventory-warm-high-cardinality` (needs the index store): also warm each tenant's
  label names with the most values (pods, containers) before anyone asks.
- `-metadata-inventory-warm-tenants`: tenants kept warm per replica.
- `-labels-cache-warm`: keep the 1h, 6h, 24h and 7d label-name presets warm.

**VictoriaLogs cost.** About one row count and one hour listing per hour of horizon on a tenant's first warm, then one
new hour per hour and the revalidation counts; each warmed label name adds about one value listing per hour. The warm
runs one bucket at a time after the replica's own calls drained, never while VictoriaLogs is short of memory or
select slots, and is shared through the peer cache.

**Trade-off.** Background VictoriaLogs work for tenants that may not come back; lower the horizon or the tenant count
on a VictoriaLogs with little headroom. `0` turns the horizon, the label-value warm and the high-cardinality warm
off (`-metadata-inventory-warm-tenants=0` means the default), and `-labels-cache-warm=false` stops the preset warm.

**Measured.** [Pod values warmed before anyone asks](real-life-scenarios.md#pod-values-warmed-before-anyone-asks).

### Large value lists (pods, containers, IDs)

**What you see.** `/label/pod/values` over 24 hours is slow even when it was asked before, and the read cache churns.

**Settings.** The [index store](configuration.md#index-store) keeps the sealed hours of large value lists as segments
in their own memory tier and disk file. It needs the disk cache (`-disk-cache-path`, `persistence.enabled` in the
chart). `-index-store-memory-bytes` and `-index-store-max-disk-bytes` size it;
`-index-store-tenant-max-bytes` keeps one tenant from taking all of it.

**VictoriaLogs cost.** Fewer reads: a stored sealed hour is served from memory, disk or a peer instead of being listed
again; the inventory's row-count revalidation still applies.

**Trade-off.** Disk space and the memory budget. A refused update to an indexed segment can require a full VictoriaLogs read. Check the index store refusal counter before raising the per-tenant limit.

**Measured.** [Index store for large value lists](real-life-scenarios.md#index-store-for-large-value-lists).

### Charts queue or answer 429

**What you see.** Level charts, volume and field breakdowns load panel by panel, or answer
`429 too many outstanding requests`; `operation="backend_heavy_query_admission"` shows long durations and
`rejected`.

**Settings.**

- `-backend-max-concurrent-heavy-queries`: stats and hits calls spanning at least
  `-backend-heavy-query-min-range` and large raw-row reads run at most this many at once per replica;
  the rest wait `-backend-heavy-query-queue-wait`, then answer 429
  ([heavy query admission](configuration.md#heavy-victorialogs-query-admission)).
- `-stats-query-range-concurrency`: `stats_query_range` calls at once per replica.
- `-drilldown-burst-window-ms`: concurrent field count queries of the Fields tab are fused into one
  VictoriaLogs call; `0` sends each on its own.

**VictoriaLogs cost.** Each heavy stats call may use up to 40% of VictoriaLogs' allowed memory, and VictoriaLogs does
not count other queries against it. The fleet-wide number of heavy calls is replicas × the limit.

**Trade-off.** Raise the limit only with VictoriaLogs memory (the sizing table in
[heavy query admission](configuration.md#heavy-victorialogs-query-admission)); keep the queue wait below the Grafana
data source timeout so a queued panel gets the documented 429 instead of a client timeout.

### Log lines of a long window are slow

**What you see.** The logs panel of a quiet service over 24 hours or more waits for many windows one after another.

**Settings.**

- `-query-range-span-max`: where the proxy would otherwise read many sparse windows one by one, it
  reads the next uncached windows with one call per span and keeps every window it proves complete in the window
  cache. `0` reads window by window.
- `-query-range-split-interval`: the window size of the window cache.
- `-query-range-prefilter-index-stats` and `-query-range-prefilter-min-windows`: the
  `/hits` prefilter that skips empty windows, used where span reads do not apply.

**VictoriaLogs cost.** Fewer calls per request; each span read scans more of the range in one call.

**Trade-off.** A larger span bounds less how much one read scans; a span that fails makes the rest of the request read
window by window.

### Long label ranges or `detected_labels` are slow on a big tenant

**What you see.** A 7-day label browser or `detected_labels` waits; `operation="backend_metadata_scan_admission"`
shows long durations, `rejected` or `shed`.

**Settings.**

- `-backend-max-concurrent-metadata-scans` and `-backend-min-concurrent-metadata-scans`:
  the ceiling and floor of the adaptive limit on long-range metadata scans per replica
  ([adaptive admission](configuration.md#adaptive-admission)). It counts the selects VictoriaLogs runs for others,
  read from its `/metrics`, so a fleet stays near one replica's limit (not behind a vmauth, whose `/metrics` has no
  such series).
- `-detected-labels-max-streams`: the streams one `detected_labels` listing reads in one call (VictoriaLogs
  v1.50+); a query with more is read label by label.

**VictoriaLogs cost.** Long scans read every row of their range; the limiter keeps them inside VictoriaLogs' memory
headroom.

**Trade-off.** A higher ceiling only helps while VictoriaLogs has memory and select slots to spare; the limiter backs
off by itself when it does not.

### Everything is slow after a restart or a rollout

**What you see.** Pages that were fast are cold again after pods restart; a new replica reads everything from
VictoriaLogs.

**Settings.**

- A disk cache (`persistence.enabled` in the chart, `-disk-cache-path` on the binary): cached answers, label
  inventory buckets, index store segments and learned warm tenants survive a restart.
- The restart hand-over (`cacheHandover.enabled` in the chart; `-cache-shutdown-flush-timeout` and
  `-cache-startup-warm-bytes` on the binary, off by default): a graceful shutdown keeps the memory hot set on disk and
  the next start loads it before `/ready` answers 200, for at most `-cache-startup-warm-timeout`
  ([restart hand-over](disk-cache.md#restart-hand-over)).
- `-cache-startup-peer-restore` (with the hand-over and a peer cache): a replica with an empty disk
  pulls the entries it owns from its peers instead ([restore from peers](disk-cache.md#restore-from-peers)).
- `-patterns-persist-path`: keeps Drilldown patterns across a restart
  ([patterns persistence](configuration.md#patterns-persistence-optional-recommended-for-drilldown)).

**VictoriaLogs cost.** None: restores read disk and peers, not VictoriaLogs. Peer restore streams are rate-limited and
yield to client requests on the serving replicas.

**Trade-off.** Disk space, and a longer start: the pod reports ready when it is warm or when the timeout passes.

**Measured.** [Logs Drilldown: patterns over 24 hours after a restart](real-life-scenarios.md#logs-drilldown-patterns-over-24-hours-after-a-restart).

### Requests are refused at admission

**What you see.** `429` with `Retry-After: 5` on many requests at once, before any VictoriaLogs call: a Drilldown
landing page of many services sends dozens of requests together.

**Settings.** `-max-concurrent`: requests admitted per replica (the chart sets a lower value than the binary). See
[tuning](tuning.md#rate-limits-and-concurrency) for the per-client rate limit.

**VictoriaLogs cost.** Bounds what one replica can send; the other limits on this page bound VictoriaLogs work more
precisely.

### Answers of past windows expire after a few minutes

**What you see.** A view of a fixed past range (yesterday, an incident window, Explore with absolute times) asks
VictoriaLogs again a few minutes after the last visit. The detected fields and labels expire after 90s, the volume and
index stats after 10s, and the series after 30s.

**Settings.** `-cache-answer-settled-ttl-<class>` keeps the answers of settled windows longer: windows that ended more
than the class's freshness boundary before now (10m for the detected, volume, index stats and query classes, 24h for
labels, label values and series). For example `-cache-answer-settled-ttl-detected-fields=1h`,
`-cache-answer-settled-ttl-volume=1h` and `-cache-answer-settled-ttl-query-range=6h`. Keep each value at or below the
retention of VictoriaLogs ([Keeping settled answers longer](configuration.md#keeping-settled-answers-longer)).

**What it does not change.** Drilldown asks for windows that end at now. Those requests are near-now, keep the near-now
TTLs and gain nothing from a settled TTL. For them the levers are `-drilldown-max-staleness` (answers within the budget,
above) and the freshness flags (`-query-range-freshness`, `-max-stats-cache-freshness`,
`-max-metadata-cache-freshness`). Lowering a freshness flag makes more windows settled and cached, and the newest data
of those windows may then be missing until the TTL ends: that is the staleness trade-off.

**VictoriaLogs cost.** Fewer reads: a repeat of a settled request inside its TTL makes no VictoriaLogs call.

**Trade-off.** A row written into a settled window after its boundary appears only after the settled TTL. A delete
through the proxy makes the tenant's settled answers unreachable, and the tenant's answers are near-now ones for
`-cache-answer-settled-delete-quiet-period` (1h by default) after it. A delete made directly in VictoriaLogs is not seen.
Memory and disk hold more entries, within their byte budgets.

## Fleet sizing

- Every per-replica limit multiplies by the replica count: heavy queries, inventory reads, background refreshes and
  admitted requests. Metadata scans are the exception where their limiter can read VictoriaLogs' own load.
- A peer cache lets replicas share inventory buckets, index store segments and cached answers, so adding a replica
  does not add VictoriaLogs reads for what another replica already read. Without it every replica reads the same
  buckets itself.
- Keep the replicas' cache settings equal. Entries scoped to forwarded credentials are shared only when every replica
  has the same `-cache-key-secret` (without one the key is derived from
  `-peer-auth-token`, and without that it differs per process).
- Roll one pod at a time with the hand-over on, so the replicas left serve and restore the new one.

## Settings at a glance

The defaults are the binary's and the Helm chart's (`—`: the chart does not set it, so the binary default applies).
A chart-managed value is set through its own chart key, not `extraArgs`.
`TestDrilldownTuningGuideMatchesFlags` fails when a row differs from the flags or the chart.

| Setting | Default | Chart | Helm value | What it changes | VictoriaLogs cost |
| --- | --- | --- | --- | --- | --- |
| `-drilldown-max-staleness` | `5m0s` | — | `extraArgs.drilldown-max-staleness` | how old a Drilldown answer served within the budget may be | none added |
| `-drilldown-answer-budget` | `1s` | — | `extraArgs.drilldown-answer-budget` | how long a Drilldown request waits before the last answer | none added |
| `-drilldown-max-background-refreshes` | `16` | — | `extraArgs.drilldown-max-background-refreshes` | background reads such answers leave running per replica | bounds background reads |
| `-metadata-max-staleness` | `10s` | — | `extraArgs.metadata-max-staleness` | how old a near-now label answer may be; memory answers of `/labels` | none added |
| `-metadata-edge-refresh-budget` | `100ms` | — | `extraArgs.metadata-edge-refresh-budget` | how long a near-now label request waits for its edge | none added |
| `-metadata-inventory-parallelism` | `4` | `4` | `extraArgs.metadata-inventory-parallelism` | bucket reads one listing runs at once | more concurrent listing calls |
| `-metadata-inventory-max-concurrent-reads` | `32` | — | `extraArgs.metadata-inventory-max-concurrent-reads` | bucket reads per replica | bounds listing calls |
| `-metadata-inventory-prefetch` | `true` | — | `extraArgs.metadata-inventory-prefetch` | reads the hours a moved window needs | a few hour listings per listing |
| `-metadata-inventory-warm-horizon` | `24h0m0s` | — | `extraArgs.metadata-inventory-warm-horizon` | hours kept warm per learned tenant | one count and listing per new hour |
| `-metadata-inventory-warm-label-values` | `8` | — | `extraArgs.metadata-inventory-warm-label-values` | label names whose values are warmed | one value listing per name and hour |
| `-metadata-inventory-warm-high-cardinality` | `2` | — | `extraArgs.metadata-inventory-warm-high-cardinality` | high-cardinality names warmed before any ask | one capped streams listing per tenant |
| `-metadata-inventory-warm-tenants` | `100` | — | `extraArgs.metadata-inventory-warm-tenants` | tenants warmed per replica | scales the warm |
| `-labels-cache-warm` | `true` | — | `extraArgs.labels-cache-warm` | label-name presets kept warm | one label-name scan per preset and refresh |
| `-disk-cache-path` | (empty) | — | `persistence.* (chart-managed)` | disk tier, index store, restart survival | fewer reads |
| `-index-store-memory-bytes` | `67108864` | — | `extraArgs.index-store-memory-bytes` | memory of the index store | fewer reads |
| `-index-store-max-disk-bytes` | `1073741824` | — | `extraArgs.index-store-max-disk-bytes` | disk of the index store | fewer reads |
| `-index-store-tenant-max-bytes` | `67108864` | — | `extraArgs.index-store-tenant-max-bytes` | index store bytes per tenant | none |
| `-backend-max-concurrent-heavy-queries` | `2` | `2` | `extraArgs.backend-max-concurrent-heavy-queries` | heavy stats and raw calls per replica | VictoriaLogs memory per heavy call |
| `-backend-heavy-query-min-range` | `6h0m0s` | — | `extraArgs.backend-heavy-query-min-range` | range from which a call is heavy | none |
| `-backend-heavy-query-queue-wait` | `20s` | `20s` | `extraArgs.backend-heavy-query-queue-wait` | how long heavy calls queue before 429 | none |
| `-stats-query-range-concurrency` | `0` | — | `extraArgs.stats-query-range-concurrency` | `stats_query_range` calls per replica (`0`: the built-in 6; `4` restores the earlier default) | concurrent stats calls |
| `-drilldown-burst-window-ms` | `50` | — | `extraArgs.drilldown-burst-window-ms` | fuses the Fields tab's count queries | fewer calls |
| `-query-range-span-max` | `24h0m0s` | — | `extraArgs.query-range-span-max` | one read for many sparse windows | fewer, larger calls |
| `-query-range-split-interval` | `1h0m0s` | `1h` | `extraArgs.query-range-split-interval` | window size of the window cache | one call per window |
| `-query-range-prefilter-index-stats` | `true` | — | `extraArgs.query-range-prefilter-index-stats` | skips empty windows with `/hits` | `/hits` calls before the window reads |
| `-query-range-prefilter-min-windows` | `8` | — | `extraArgs.query-range-prefilter-min-windows` | windows before the prefilter runs | none |
| `-backend-max-concurrent-metadata-scans` | `8` | `8` | `extraArgs.backend-max-concurrent-metadata-scans` | ceiling of long metadata scans per replica | long scans read every row of their range |
| `-backend-min-concurrent-metadata-scans` | `1` | `1` | `extraArgs.backend-min-concurrent-metadata-scans` | floor of that limit | as above |
| `-detected-labels-max-streams` | `50000` | — | `extraArgs.detected-labels-max-streams` | streams one `detected_labels` listing reads | one call, or one per label above it |
| `-max-concurrent` | `100` | `64` | `extraArgs.max-concurrent` | requests admitted per replica | bounds what one replica sends |
| `-cache-shutdown-flush-timeout` | `0` | `60` | `cacheHandover.shutdownFlushTimeoutSeconds (chart-managed)` | restart hand-over written at shutdown (chart: seconds, with `cacheHandover.enabled`) | none |
| `-cache-startup-warm-bytes` | `0` | `134217728` | `cacheHandover.startupWarmBytes (chart-managed)` | bytes warmed before ready (chart: with `cacheHandover.enabled`) | none |
| `-cache-startup-warm-timeout` | `2m0s` | `120` | `cacheHandover.startupWarmTimeoutSeconds (chart-managed)` | longest `/ready` waits for the warm-up (chart: seconds, with `cacheHandover.enabled`) | none |
| `-cache-startup-peer-restore` | `true` | `true` | `cacheHandover.peerRestore (chart-managed)` | restore from peers when the disk is empty (chart: with `cacheHandover.enabled`) | none |
| `-cache-answer-settled-ttl-detected-fields` | `0` | — | `extraArgs.cache-answer-settled-ttl-detected-fields` | how long a settled `detected_fields` answer is kept (`0`: the near-now 90s); the other classes have the same flag | fewer reads of past windows |
| `-patterns-persist-path` | (empty) | — | `extraArgs.patterns-persist-path` | patterns kept across restarts | fewer pattern reads after a restart |
