---
sidebar_label: Real-Life Scenarios
description: What a Grafana user does with the label browser and Logs Drilldown patterns, measured before a change, after it, and on Loki.
---

# Real-life scenarios

Each scenario is something a user does, measured before a shipped change, after it, and on Loki where Loki was
measured, with the VictoriaLogs cost.

**All figures come from a few runs on one local test stack** (one machine, generated data). They are not production
figures and not a capacity statement. Different tables come from different runs, data sets and builds: compare columns
inside one table, not across tables.

The tables are generated from the measurement records in
[`bench/scenarios/results`](https://github.com/ReliablyObserve/loki-vl-proxy/tree/main/bench/scenarios/results) by
`go run ./test/scenarios`; CI fails when a table differs from its record. The records are a point-in-time measurement
of the named builds and are not measured again by CI.

In the tables, "main" is the build before the change and "change" is the pull request's build. "VL calls" are the
proxy's calls to VictoriaLogs for the request or page load, "VL s" the VictoriaLogs time the proxy recorded for them.
A list such as `a / b` shows every sample, `a-b` the lowest and highest. No timing contains a fixed wait of the test
harness: API timings are the request, the label browser is timed from the click until the first value is visible, a
Logs Drilldown page from navigation to the end of its last backend response (the quiet period that detects the end is
not counted).

## Recent label names in Explore

Open the label browser for the last 15 minutes. A busy service wrote throughout that range, but a batch job last ran just before it. Only the batch job carries the `job` label. Listing names just inside the selected range missed `job`. The proxy now includes it, as Loki did with the streams still in memory. Selecting `job` can still yield an empty value list for those 15 minutes.

Move the window back to a quiet period before the first recent event. Keep it inside the last three hours. By default the proxy returns no names. Enable [the active index](configuration.md#recent-label-names) to keep seeing the services' label names, as in the live Loki response. Loki can return a different list after it publishes its index.

To compare the lists, replay unfiltered `GET /loki/api/v1/labels` with the same explicit bounds against Loki and the proxy. On a cold lookup the default checks VictoriaLogs stream names inside the range and on either side within the last three hours. The active index reads the three hours together and can reuse the result when you move the window.

## Label browser: pod values over 24 hours

A user opens the label browser in Grafana Explore, or an API client asks `/loki/api/v1/label/pod/values`, over the last
24 hours on a tenant with hundreds of thousands of pods.

**The answers are not the same size as Loki's.** The proxy lists the values of the requested window. Loki lists more:
see [Why Loki lists more pods](#why-loki-lists-more-pods). Loki times in these tables are for its larger answer.

### Index store for large value lists

With the disk cache on, the proxy keeps the sealed hours of a large value list in its own
[index store](configuration.md#index-store). "warmed" is a fresh proxy process after its background warm; "replica B"
is the second replica of a two-replica ring.

[//]: # (scenario:values-index:start)

Measured 2026-11-29 for [#1880](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1880) (merged as `b9849ba88`). Main `4ff841daf`, change `72d8146ce`. Stack: local A/B stack: VictoriaLogs v1.54.0, Loki 3.7.10 with its own defaults, proxies as host processes. Data: 7.4 million rows over 26 hours, no writer during the runs.

| pod values request | main | change | Loki (first and repeat) | values listed: main / change / Loki |
| --- | --- | --- | --- | --- |
| `pod 24h first ask` | 1.52 / 1.08 s; 82 calls, 2.50-3.83 VL s | 0.94 / 0.86 s; 82 calls, 2.25-2.35 VL s | 1.10-1.15 s | 323,351-323,801 / 323,160-323,578 / 350,919 |
| `pod 24h exact repeat` | 0.30 / 0.32 s; 5 calls, 0.023-0.026 VL s | 0.25 / 0.24 s; 6 calls, 0.023-0.027 VL s | 1.10-1.15 s | 323,351-323,801 / 323,160-323,578 / 350,919 |
| `pod 24h moved 60s` | 0.29 / 0.28 s; 6 calls, 0.009-0.010 VL s | 0.30 / 0.22 s; 6-22 calls, 0.009-0.18 VL s | 1.10-1.15 s | 323,124-323,578 / 322,938-323,351 / 350,919 |
| `pod 24h warmed` | 0.85 / 0.88 s; 43-57 calls, 2.15-2.22 VL s | 0.28 / 0.30 s; 21-35 calls, 0.14-0.17 VL s | 1.10-1.15 s | 323,312-323,726 / 323,087-323,501 / 350,919 |
| `pod 24h after restart` | 0.34 / 0.39 s; 17-29 calls, 0.070-0.20 VL s | 0.27 / 0.29 s; 15-26 calls, 0.071-0.14 VL s | 1.10-1.15 s | 323,916-323,924 / 323,921-323,923 / 350,919 |
| `pod 24h replica B` | 1.06 / 1.18 s; 44-59 calls, 2.10-2.42 VL s | 0.31 / 0.30 s; 20-21 calls, 0.17-0.18 VL s | 1.10-1.15 s | 323,198-323,578 / 323,014-323,388 / 350,919 |
| `pod {service_name="api-gateway"} 24h warmed` | 0.19 / 0.18 s; 42 calls, 0.53-0.54 VL s | 0.15 / 0.17 s; 42-43 calls, 0.48-0.54 VL s | 0.46-0.71 s | 47,435-47,496 / 47,404-47,464 / 51,470 |
| `pod {service_name="api-gateway"} 24h replica B` | 0.18 / 0.20 s; 43-44 calls, 0.50-0.58 VL s | 0.17 / 0.21 s; 41-42 calls, 0.54-0.67 VL s | 0.46-0.71 s | 47,420-47,475 / 47,394-47,446 / 51,470 |

Proxy samples in this table that answered 200 with the same answer as a reference main proxy: 32 of 32.

[//]: # (scenario:values-index:end)

### Logs Drilldown when VictoriaLogs is slow

Logs Drilldown asks for its windows relative to now, so every visit and every refresh moves them and misses the
response cache. With VictoriaLogs answering each call in 4 seconds, the landing page waited for its service list
before it asked for any chart, and the service page waited for its labels and fields. With `-drilldown-max-staleness`
(default `5m`) such a request reads VictoriaLogs in the background and waits at most `-drilldown-answer-budget`
(default `1s`); when the read is slower it gets the last answer of the same view, marked `X-Proxy-Stale-Response`
([configuration](configuration.md)). A first visit has no last answer and waits, as before. The level charts and log
samples of the landing page are not covered by this and set its complete time.

[//]: # (scenario:drilldown-answer-budget:start)

Measured 2026-11-30 for [#1909](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1909). Main `b24472860`, change `1ee2ed9a7` (Grafana pages); API requests: main `13245095c`, change `448580268`. Stack: local host stack: VictoriaLogs v1.54.0 in process behind a shim delaying every call by 4 s (one shim per build), proxies as host processes with a disk cache, Grafana 13.3.1 with Logs Drilldown 3.2.0. Data: 800,000 generated rows over 26 hours, 40 services, written once (no new rows during the runs); API: the Drilldown metadata requests over the last 3h, a cold round and then every 60 s (measured again on a new 800,000-row set; the same requests to both builds behind undelayed VictoriaLogs answered equal bodies, query statistics left out; detected_labels and detected_fields were response-cache hits in the rounds before, so at the round 5 minutes after the first ask both builds read VictoriaLogs again; a run of the change's earlier head 1ee2ed9a7 against 448580268 matched round by round); Grafana pages: a first visit, a second visit once the first finished, and a third visit more than 5 minutes after the second, main and change in parallel; every request Grafana sent was sent again unchanged to main behind an undelayed VictoriaLogs and its answer compared with the one Grafana got (query statistics left out); Loki not measured (the data is not in Loki).

| Drilldown request, 3h | first ask: main | first ask: change | refreshed every 60 s: main | refreshed every 60 s: change |
| --- | --- | --- | --- | --- |
| `index/volume` (service list) | 8.04 s, 6 VL calls | 8.04 s, 6 VL calls | 4.01-4.02 s | 1.00 s |
| `labels?query=…` | 8.02 s, 22 VL calls | 8.02 s, 22 VL calls | 8.11 s | 1.00 s |
| `label/pod/values?query=…` | 16.06 s, 45 VL calls | 16.06 s, 45 VL calls | 20.02-20.04 s | 1.00 s |
| `detected_labels` | 12.05 s, 3 VL calls | 12.05 s, 3 VL calls | 0.000-12.01 s | 0.000-12.01 s |
| `detected_fields` | 4.02 s, 1 VL calls | 4.02 s, 1 VL calls | 0.000-4.02 s | 0.000-4.02 s |
| `index/stats` | 4.01 s, 1 VL calls | 4.01 s, 1 VL calls | 4.01-4.02 s | 1.00 s |

| Logs Drilldown page in Grafana (first chart / complete) | main, first visit | change, first visit | main, second visit | change, second visit | main, past 5 minutes | change, past 5 minutes |
| --- | --- | --- | --- | --- | --- | --- |
| landing | 17.33 / 61.81 s | 17.33 / 61.81 s | 9.28 / 37.48 s | 6.17 / 34.48 s | 13.33 / 49.35 s | 13.24 / 49.35 s |
| service-logs | 5.28 / 13.21 s | 5.19 / 13.16 s | 5.22 / 9.20 s | 5.16 / 9.15 s | 5.20 / 13.15 s | 5.19 / 13.16 s |
| service-labels | 5.25 / 9.38 s | 5.25 / 9.38 s | 5.21 / 9.34 s | 5.17 / 9.32 s | 17.19 / 17.18 s | 6.24 / 13.19 s |
| service-fields | 5.20 / 9.30 s | 5.20 / 9.30 s | 5.18 / 9.14 s | 5.17 / 9.15 s | 5.17 / 13.13 s | 5.14 / 13.12 s |
| service-patterns | - / 9.14 s | - / 9.14 s | - / 9.14 s | - / 9.15 s | - / 13.14 s | - / 13.15 s |

Answers differ from the exact answer for that request in 7 places (requests of 430 checked):

- change, second visit, landing: 1 of 43 (index/volume)
- main, second visit, service-labels: 1 of 10 (detected_labels)
- change, second visit, service-labels: 1 of 10 (detected_labels)
- main, second visit, service-fields: 1 of 8 (detected_labels)
- change, second visit, service-fields: 1 of 8 (detected_labels)
- main, second visit, service-patterns: 1 of 5 (detected_labels)
- change, second visit, service-patterns: 1 of 5 (detected_labels)

[//]: # (scenario:drilldown-answer-budget:end)

#### A new time range

Moving the time picker from the default 15 minutes to 3 hours made the first list requests of the new range wait for
every uncached bucket, because the last answer of a view is kept per window length. Now a list request (labels, label
values, detected labels and fields) of a range the view has no answer of yet gets, within the budget, the last answer
of the longest shorter range of the same view inside its window, with Loki's `warnings` field (`still loading,
refresh to see more`): it lists part of the window. The next request after the background read is exact. A replica
looks the shorter ranges up only while its recent reads take at least half the budget, or before its first read. Volume and
index stats, whose numbers a shorter window lowers, wait as before.

[//]: # (scenario:drilldown-new-range:start)

Measured 2026-12-01 for #1821 (item 3). Main `8dfdcff51`, change `ab719e418`. Stack: local stack in one VM: Loki 3.7.10, VictoriaLogs v1.54.0 (a storage node and a select node), Grafana 13.3.1 with Logs Drilldown 3.2.0, three proxy replicas per build as host processes with disk caches and the peer cache behind one load balancer, a shim delaying every VictoriaLogs call by 4 s. Data: 40 services over 6 hours and one busy selector `{cluster="c1", namespace="ns1", container="ingress"}` with 40 stored attributes per line over 3.5 hours, new lines every second; Drilldown requests through Grafana's datasource resources with the Drilldown header, sent together as a page sends them: a 15m round, a 3h round right after it, and the 3h round again 40 s later, two runs per build interleaved (main, change, main, change), each on new proxies.

| Drilldown request | 15m: main | 15m: change | 3h right after: main | 3h right after: change | 3h 40 s later: main | 3h 40 s later: change |
| --- | --- | --- | --- | --- | --- | --- |
| `labels` | 8.13-8.20 s | 8.08-8.24 s | 8.07-8.08 s | 1.02-1.03 s (partial in 2 of 2) | 1.02-1.10 s | 1.05-1.09 s |
| `labels {sel}` | 8.14-8.19 s | 8.08-8.21 s | 8.06-8.07 s | 1.02-1.03 s (partial in 2 of 2) | 1.02-1.10 s | 1.05-1.08 s |
| `label/pod/values` | 12.15-12.21 s | 12.15-12.23 s | 16.10-16.13 s | 1.02-1.04 s (partial in 2 of 2) | 1.02-1.10 s | 1.05-1.08 s |
| `detected_labels` | 8.19-8.23 s | 8.17-8.26 s | 8.07-8.12 s | 1.02-1.04 s (partial in 2 of 2) | 0.020-0.10 s | 0.090-1.05 s |
| `detected_fields` | 4.16-4.26 s | 4.11-4.32 s | 4.12-4.13 s | 1.02-1.05 s (partial in 2 of 2) | 0.010-0.10 s | 0.090-1.05 s |

A second replica that never answered the 15m range, asked for `/labels` over 3h: main 8.04 s, change 1.01 s (partial in 1 of 1).

[//]: # (scenario:drilldown-new-range:end)

### Logs Drilldown charts while VictoriaLogs is slow

Each service's level chart on the landing page, and the charts of the service page, are metric `query_range` requests
over a window that moves with every visit and refresh. The settled part of the window is in the proxy's caches; only
the newest minutes are read from VictoriaLogs, one call, which took 4 seconds here. With `-drilldown-max-staleness`
(default `5m`) a chart seen before waits at most `-drilldown-answer-budget` (default `1s`) for that read; when it is
slower, the chart gets the exact answer of its window up to the newest settled step, followed by its previous answer's
own points up to that answer's end, with Loki's warning `still loading, refresh to see more`
([configuration](configuration.md)). Nothing after the previous answer's end is shown and nothing is zero-filled; the
read completes in the background for the next refresh. Grafana receives the warning as a notice on the chart's data;
Logs Drilldown 3.2.0 does not display it, so in Drilldown the warning is data only: the `X-Proxy-Stale-Response`
header and the warning are there for API clients and Explore, and a Drilldown user sees the chart complete up to its
newest point. A chart whose background read finds no room in the tenant's share of
`-drilldown-max-background-refreshes` is answered the same way at once, and its read waits for the next free slot, so
the following refresh has the new values.

[//]: # (scenario:drilldown-chart-partial:start)

Measured 2026-12-02 for [#1922](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1922). Main `b7901e191`, change `14114c5e0`. Stack: local stack in a Colima VM and on the host: VictoriaLogs v1.54.0 behind a shim delaying every call by 4 s (one shim per proxy build), Loki 3.7.10, Grafana 13.3.1 with Logs Drilldown 3.2.0, one datasource per build; Playwright Chromium. Data: about 780,000 generated JSON rows over 26 hours, 20 services, pushed with the same timestamps to VictoriaLogs and Loki, plus a live feed of 40 rows every 2 s; Drilldown pages over the last 3h for service svc-01: a first visit and a second visit 2 minutes after it started, two rounds with the order of the builds swapped, each proxy started with empty caches; every request Grafana sent to a proxy was sent again unchanged to main (b7901e191) behind an undelayed VictoriaLogs, the reference, and its answer compared with the one Grafana got (query statistics left out); Loki's answers are not compared (other payloads), only its timings.

| Logs Drilldown page in Grafana (first chart / complete) | main, first visit | change, first visit | Loki, first visit | main, second visit | change, second visit | Loki, second visit |
| --- | --- | --- | --- | --- | --- | --- |
| landing | 17.55 / 61.71 s | 17.48 / 61.63 s | 1.79 / 2.35 s | 6.54 / 34.77 s | 3.67 / 24.65 s | 1.89 / 2.50 s |
| service-logs | 5.44 / 13.43 s | 5.57 / 13.57 s | 1.62 / 1.64 s | 5.54 / 9.51 s | 2.60 / 9.60 s | 1.78 / 1.70 s |
| service-labels | 5.42 / 9.34 s | 5.54 / 9.50 s | 1.66 / 1.69 s | 5.52 / 9.47 s | 2.54 / 9.45 s | 1.63 / 1.65 s |
| service-fields | 5.41 / 9.38 s | 5.65 / 9.64 s | 1.72 / 1.68 s | 5.51 / 9.49 s | 2.54 / 9.44 s | 1.72 / 1.70 s |
| service-patterns | - / 9.36 s | - / 9.56 s | - / 1.53 s | - / 9.49 s | - / 9.39 s | - / 1.54 s |

| Landing page charts | charts | answered partial | newest point before the request's end (median / max) | newest point before the reference answer's (median / max) |
| --- | --- | --- | --- | --- |
| main, first visit | 40 | 0 | 10.45 / 16.60 s | 0.000 / 0.000 s |
| change, first visit | 40 | 0 | 12.10 / 18.80 s | 0.000 / 0.000 s |
| main, second visit | 40 | 0 | 8.30 / 12.70 s | 0.000 / 0.000 s |
| change, second visit | 40 | 40 | 273.35 / 283.00 s | 270.00 / 280.00 s |

Apart from the partial charts, answers differ from the reference's answer for that request in 18 places (requests of 584 checked):

- main, cold, service-logs: 1 of 6 (detected_fields)
- main, cold, service-labels: 1 of 9 (detected_fields)
- main, cold, service-fields: 1 of 10 (detected_fields)
- main, cold, service-patterns: 1 of 5 (detected_fields)
- main, second visit, landing: 1 of 43 (index/volume)
- main, second visit, service-logs: 1 of 6 (detected_fields)
- main, second visit, service-labels: 1 of 9 (detected_fields)
- main, second visit, service-fields: 1 of 10 (detected_fields)
- main, second visit, service-patterns: 1 of 5 (detected_fields)
- main, second visit, landing: 1 of 43 (index/volume)
- main, second visit, service-logs: 1 of 6 (detected_fields)
- main, second visit, service-labels: 1 of 9 (detected_fields)
- main, second visit, service-fields: 1 of 10 (detected_fields)
- main, second visit, service-patterns: 1 of 5 (detected_fields)
- change, second visit, landing: 1 of 43 (index/volume)
- change, second visit, service-logs: 1 of 6 (detected_fields)
- change, second visit, landing: 1 of 43 (index/volume)
- change, second visit, service-logs: 1 of 6 (detected_fields)

[//]: # (scenario:drilldown-chart-partial:end)

### Pod values warmed before anyone asks

The first time anyone asks for a high-cardinality label such as `pod` on a tenant, VictoriaLogs reads every stream of
the window. With the index store on, the proxy's warm finds those labels itself (one capped VictoriaLogs streams
listing of the tenant's last sealed hour) and fills them before the first ask
([configuration](configuration.md#warm-horizon)). In every row below, `pod` was never asked on that proxy process
before the timed request: "tenant learned" is a fresh process that answered one `/labels`; "after restart" is a process
that learned the tenant from `/labels`, warmed, and was restarted with its disk; "replica B" is a new replica on a
two-replica ring whose other replica learned the tenant and warmed. In the last two rows the warm ran before the
restart or on the other replica, and the timed process read its segments from its disk or from that replica.

[//]: # (scenario:values-startup-warm:start)

Measured 2026-11-30 for [#1898](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1898). Main `0d01ea760`, change `9c1e5d6de`. Stack: local A/B stack: VictoriaLogs v1.54.0, Loki 3.7.10, proxies as host processes with a disk cache, Grafana 13.3.1 with the stack's pinned plugins. Data: 7.4 million rows over 26 hours, about 13,500 streams an hour, no writer during the runs; the host ran other Go test suites during the API runs (load average 6-30), so absolute times are noisy: compare columns of one table.

| values request | main | change | Loki (first and repeat) | values listed: main / change / Loki |
| --- | --- | --- | --- | --- |
| `pod 24h first ask, tenant learned` | 1.42 / 1.31 s; 82 calls, 3.14-3.64 VL s | 0.35 / 0.29 s; 23-25 calls, 0.17 VL s | 0.38-0.70 s | 316,237-316,802 / 315,981-316,539 / 350,788 |
| `pod 24h first ask after restart` | 2.11 / 1.54 s; 83 calls, 4.38-5.45 VL s | 0.46 / 0.29 s; 35 calls, 0.20-0.33 VL s | 0.38-0.70 s | 317,291-317,856 / 317,028-317,558 / 350,788 |
| `pod 24h first ask on replica B` | 1.34 / 1.31 s; 82 calls, 3.11-3.40 VL s | 0.40 / 0.29 s; 22-24 calls, 0.17-0.24 VL s | 0.38-0.70 s | 316,091-316,612 / 315,794-316,311 / 350,788 |
| `env 24h first ask, tenant learned` | 0.57 / 0.11 s; 8 calls, 0.11-0.41 VL s | 0.17 / 0.24 s; 6 calls, 0.075-0.077 VL s | 0.041-0.060 s | 1 / 1 / 1 |
| `namespace 24h first ask, tenant learned` | 0.40 / 0.084 s; 10-11 calls, 0.091-0.48 VL s | 0.073 / 0.068 s; 10 calls, 0.070-0.077 VL s | 0.051-0.068 s | 6 / 6 / 6 |
| `container 24h first ask, tenant learned` | 0.77 / 0.090 s; 19-20 calls, 0.10-0.84 VL s | 0.10 / 0.098 s; 20 calls, 0.11 VL s | 0.044-0.061 s | 15 / 15 / 15 |
| `app {namespace=prod} 24h first ask, tenant learned` | 0.63 / 0.10 s; 14-15 calls, 0.11-0.73 VL s | 0.12 / 0.088 s; 13 calls, 0.095-0.13 VL s | 0.036-0.049 s | 9 / 9 / 9 |

Proxy samples in this table that answered 200 with the same answer as a reference main proxy: 28 of 28.

| background warm (VictoriaLogs cost) | main | change |
| --- | --- | --- |
| `first warm after /labels` | 44-48 calls, 3.08 VL s | 93 calls, 4.20-4.47 VL s |
| `startup warm after restart` | 0 calls, 0.000 VL s | 0 calls, 0.000 VL s |
| `replica B startup warm` | 0 calls, 0.000 VL s | 0 calls, 0.000 VL s |

| in Grafana (click to first value visible) | main | change | Loki |
| --- | --- | --- | --- |
| Explore label browser, `pod` over 24h, first pick after a restart | 1.91 / 2.13 / 2.12 s; 102 VL calls | 0.77 / 1.26 / 0.69 s; 54 VL calls | 1.40 / 4.58 / 2.37 s |

[//]: # (scenario:values-startup-warm:end)

### In Grafana

The change measured here sizes the buffers of large value answers
([#1885](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1885)). For a single user its page times are close to
main's; both builds already include the index store. The first load of each page is the first one after the stack
started.

The answers on the 24-hour pages were not compared with Loki's, so their Loki times may be for different content. On
the 1-hour breakdown page the captures record three explained differences from Loki: detected fields, detected label
cardinality, and each backend's own Drilldown limits.

[//]: # (scenario:pages:start)

Measured 2026-11-29 for [#1885](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1885) (merged as `9e53785c2`). Main `b6ab19be7`, change `bd6e3df3f`. Stack: local visual stack (bench/visual/stack.py): VictoriaLogs and Loki seeded with 24 hours, Grafana with the pinned Logs Drilldown.

| page | main | change | Loki |
| --- | --- | --- | --- |
| Explore label browser, click `pod`, 24h: click to first value visible, first load | 1.47 s; 126 VL calls | 1.50 s; 126 VL calls | 1.66 s |
| Explore label browser, click `pod`, 24h: click to first value visible, later loads | 0.58 / 0.56 s; 6-8 VL calls | 0.51 / 0.51 s; 6-8 VL calls | 1.71 / 1.93 s |
| Explore label browser, click `service_name`, 24h: click to first value visible, first load | 0.36 s; 43 VL calls | 0.35 s; 43 VL calls | 0.35 s |
| Explore label browser, click `service_name`, 24h: click to first value visible, later loads | 0.27 / 0.26 s; 7 VL calls | 0.27 / 0.26 s; 7 VL calls | 0.35 / 0.49 s |
| Logs Drilldown, a service's labels, 24h: navigation to last backend response, first load | 3.19 s; 106 VL calls | 2.92 s; 103 VL calls | 13.56 s |
| Logs Drilldown, a service's labels, 24h: navigation to last backend response, later loads | 1.78 / 1.67 s; 40-44 VL calls | 1.72 / 1.66 s; 40-44 VL calls | 4.01 / 4.17 s |
| Logs Drilldown, `pod` breakdown, 1h: navigation to last backend response, first load | 1.26 s; 24 VL calls | 1.25 s; 24 VL calls | 2.10 s |
| Logs Drilldown, `pod` breakdown, 1h: navigation to last backend response, later loads | 1.17 / 1.19 s; 0 VL calls | 1.17 / 1.19 s; 0 VL calls | 7.16 / 7.42 s |
| `pod` values request inside the label browser, first load | 1.42 s | 1.46 s | 1.37 s |
| `pod` values request inside the label browser, later loads | 0.30 / 0.28 s | 0.24 / 0.23 s | 1.43 / 1.65 s |

Backend requests of these page loads that did not answer 200: 0 of 261.

On later loads the first backend request starts 0.67-1.11 s after navigation (Grafana's own start-up, part of the Logs Drilldown page times; the label browser is timed from its click).

Answer comparison of the page captures (a separate run on the same kind of stack; `n/a` means the answers were not compared with Loki):

| page capture | run | main equals change, backend requests | change against Loki |
| --- | --- | --- | --- |
| dd-label-pod-over-series-limit 1h | cold | 7/7 | 4/7 identical, 3 explained |
| dd-labels 24h | cold | 16/16 | n/a |
| explore-label-browser-pod 24h | cold | 3/3 | n/a |
| explore-label-browser 24h | cold | 3/3 | n/a |
| dd-label-pod-over-series-limit 1h | warm | 7/7 | 4/7 identical, 3 explained |
| dd-labels 24h | warm | 16/16 | n/a |
| explore-label-browser-pod 24h | warm | 3/3 | n/a |
| explore-label-browser 24h | warm | 3/3 | n/a |

[//]: # (scenario:pages:end)

The same pages' `pod` listing through the API, one request per cell:

[//]: # (scenario:values-asks:start)

Measured 2026-11-29 for [#1885](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1885) (merged as `9e53785c2`). Main `b6ab19be7`, change `bd6e3df3f`. Stack: local visual stack (bench/visual/stack.py): VictoriaLogs and Loki seeded with 24 hours, Grafana with the pinned Logs Drilldown.

| pod values, one ask each | main | change | Loki | values listed: main / change / Loki |
| --- | --- | --- | --- | --- |
| `pod 24h`, first | 0.25 s | 0.20 s | 1.11 s | 319,735 / 319,735 / 323,558 |
| `pod 24h`, repeat | 0.002 s | 0.002 s | 1.47 s | 319,735 / 319,735 / 323,558 |
| `pod 24h`, moved 6 min | 0.26 s | 0.22 s | 1.10 s | 321,085 / 321,085 / 323,558 |
| `pod {service_name=api-gateway} 24h`, first | 0.15 s | 0.17 s | 0.54 s | 46,792 / 46,792 / 47,350 |
| `pod {service_name=api-gateway} 24h`, repeat | 0.001 s | 0.001 s | 0.74 s | 46,792 / 46,792 / 47,350 |
| `pod {service_name=api-gateway} 24h`, moved 6 min | 0.051 s | 0.047 s | 0.54 s | 46,986 / 46,986 / 47,350 |
| `pod 6h`, first | 0.055 s | 0.045 s | 1.04 s | 81,005 / 81,005 / 323,558 |
| `pod 6h`, repeat | 0.001 s | 0.001 s | 1.08 s | 81,005 / 81,005 / 323,558 |
| `pod 6h`, moved 6 min | 0.097 s | 0.086 s | 1.22 s | 81,008 / 81,008 / 323,558 |

Requests where main and the change returned the same body (SHA of the answer): 9 of 9.

[//]: # (scenario:values-asks:end)

### First listing of other label names

The proxy keeps the values of each tenant's most requested label names warm
(`-metadata-inventory-warm-label-values`). This did **not** change the `pod` listing in a meaningful way, because large
value lists were not warmed at that point, and several requests stayed slower than Loki. Main was measured earlier than
the change and Loki, so Loki's caches were warm in its column. VictoriaLogs calls include the background reads the
request started. Standing and first-warm costs are described in
[#1875](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1875) and [configuration](configuration.md).

Each sample asks a window ending at its own time while the seeded data had stopped earlier, so the value counts differ
between columns, most on short windows. Where Loki listed no values, its time is for an empty answer.

[//]: # (scenario:values-warm:start)

Measured 2026-11-29 for [#1875](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1875) (merged as `4ff841daf`). Main `2c40a7ad3`, change `d9e73e4c0`. Stack: local A/B stack: VictoriaLogs v1.54.0, Loki 3.7.10 with its own defaults, proxies as host processes. Data: 7.45 million lines over 26 hours.

| first values listing | main | change | Loki | values listed: main / change / Loki |
| --- | --- | --- | --- | --- |
| `env 1h` | 0.024 / 0.016 s; 32 calls, 0.057-0.081 VL s | 0.008 / 0.012 / 0.013 s; 32-40 calls, 0.027-0.040 VL s | 0.002 / 0.002 / 0.002 s | 1 / 1 / 0 |
| `service_name 1h` | 0.012 / 0.009 s; 16 calls, 0.028-0.039 VL s | 0.010 / 0.008 / 0.004 s; 16-20 calls, 0.012-0.031 VL s | 0.001 / 0.002 / 0.001 s | 15 / 15 / 0 |
| `service_name {env=production} 1h` | 0.012 / 0.009 s; 16 calls, 0.027-0.028 VL s | 0.009 / 0.007 / 0.004 s; 16-20 calls, 0.013-0.026 VL s | 0.001 / 0.002 / 0.001 s | 15 / 15 / 0 |
| `env 6h` | 0.10 / 0.10 s; 42 calls, 0.39-0.41 VL s | 0.013 / 0.011 / 0.020 s; 17-21 calls, 0.016-0.028 VL s | 0.011 / 0.012 / 0.011 s | 1 / 1 / 1 |
| `service_name 6h` | 0.034 / 0.034 s; 21 calls, 0.12-0.13 VL s | 0.011 / 0.013 / 0.017 s; 16-20 calls, 0.038-0.061 VL s | 0.027 / 0.028 / 0.027 s | 15 / 15 / 15 |
| `service_name {env=production} 6h` | 0.038 / 0.030 s; 21-25 calls, 0.11-0.14 VL s | 0.024 / 0.036 / 0.023 s; 21-25 calls, 0.086-0.13 VL s | 0.028 / 0.029 / 0.029 s | 15 / 15 / 15 |
| `env 24h` | 0.80 / 0.75 s; 78-86 calls, 2.95-3.13 VL s | 0.025 / 0.043 / 0.043 s; 15-21 calls, 0.029-0.049 VL s | 0.051 / 0.051 / 0.051 s | 1 / 1 / 1 |
| `service_name 24h` | 0.18 / 0.14 s; 39-43 calls, 0.56-0.71 VL s | 0.072 / 0.057 / 0.055 s; 16 calls, 0.18-0.23 VL s | 0.060 / 0.061 / 0.062 s | 15 / 15 / 15 |
| `service_name {env=production} 24h` | 0.16 / 0.16 s; 39-43 calls, 0.63-0.65 VL s | 0.16 / 0.13 / 0.13 s; 39 calls, 0.52-0.61 VL s | 0.063 / 0.064 / 0.065 s | 15 / 15 / 15 |
| `namespace 24h` | 0.75 / 0.68 s; 78-86 calls, 2.67-2.95 VL s | 0.10 / 0.079 / 0.096 s; 16-19 calls, 0.084-0.10 VL s | 0.058 / 0.058 / 0.059 s | 6 / 6 / 6 |
| `pod 24h` | 1.05 / 1.02 s; 78-86 calls, 2.88-3.02 VL s | 0.96 / 0.85 / 0.88 s; 48-51 calls, 2.21-2.38 VL s | 0.48 / 0.47 / 0.41 s | 314,291-316,053 / 310,054-311,327 / 350,782 |
| `namespace {cluster=us-east-1} 24h` | 0.72 / 0.71 s; 79-84 calls, 2.67-2.74 VL s | 0.085 / 0.095 / 0.092 s; 17-19 calls, 0.088-0.098 VL s | 0.053 / 0.11 / 0.053 s | 6 / 6 / 6 |
| `pod {service_name=api-gateway} 1h` | 0.016 / 0.010 s; 32 calls, 0.033-0.050 VL s | 0.006 / 0.009 / 0.009 s; 32-50 calls, 0.021-0.029 VL s | 0.001 / 0.002 / 0.002 s | 571-833 / 0-136 / 0 |
| `pod {service_name=api-gateway} 24h` | 0.41 / 0.38 s; 78 calls, 1.35-1.49 VL s | 0.25 / 0.26 / 0.23 s; 48-55 calls, 0.69-0.82 VL s | 0.13 / 0.13 / 0.16 s | 46,041-46,304 / 45,416-45,601 / 51,401 |

Proxy samples in this table that answered 200 with the same answer as a reference main proxy: 70 of 70.

[//]: # (scenario:values-warm:end)

## Logs Drilldown: patterns over 6 and 24 hours next to Loki

A user opens the patterns of a service, an environment or a level in Logs Drilldown over 6 or 24 hours. Loki's pattern
ingester keeps three hours, in chunks of one hour from each cluster's first sample; the proxy answers a range over the
retention the same way by default (`-patterns-full-range=false`), and charts the whole range when `-patterns-full-range=true` is set. The state trains from `-patterns-train-horizon` back (default 6h) so each cluster's first sample, which
sets its chunk edges, is the one Loki saw ([patterns](patterns.md)). The 24h rows read the same 6.3 hours of data as
the 6h rows, because that is how much the stack holds.

[//]: # (scenario:patterns-chunks:start)

Measured 2026-12-22, one local stack (host proxies, GOMAXPROCS=4, GOMEMLIMIT=2GiB, Loki 3.7.10 and VictoriaLogs on the
stack, 1.8 million lines over 6.3 hours). Main `8ffaa3689`; change: the local head of the patterns chunk-model branch.
Samples are the settled answer (the state built) of a window moved by 60 seconds; the patterns Loki shows are the ones
with 30 lines or more in its window, the proxy shows one more in the environment row.

| selector | range | Loki: patterns / samples | main, full range off: patterns / samples | change, full range off: patterns / samples | change, default (full range on): patterns / samples |
| --- | --- | --- | --- | --- | --- |
| `{service_name="cache-redis"}` | 6h | 11 / 1,092 | 11 / 1,221 | 11 / 1,218 | 11 / 2,487 |
| `{env="production"}` | 6h | 97 / 6,872 | 98 / 7,672 | 98 / 7,662 | 98 / 18,231 |
| `{level="info"}` | 6h | 80 / 5,316 | 80 / 5,919 | 80 / 5,898 | 80 / 14,755 |
| `{service_name="cache-redis"}` | 24h | 11 / 299 | 11 / 330 | 11 / 330 | 11 / 692 |
| `{env="production"}` | 24h | 97 / 2,340 | 98 / 2,602 | 98 / 2,596 | 98 / 5,718 |
| `{level="info"}` | 24h | 80 / 1,902 | 80 / 2,108 | 80 / 2,100 | 80 / 4,726 |

The first request of a selector with more than 200,000 lines is answered from VictoriaLogs' counts while the state
builds, so its answer is not Loki's (the registered first-ask behaviour); every later request is the state's.

| selector | range | Loki cold | main cold / calls | change cold / calls | change repeat / calls | change moved window / calls | change RSS |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `{service_name="cache-redis"}` | 6h | 0.03 s | 0.12 s / 2 | 0.20 s / 3 | 1 ms / 0 | 0.02 s / 1 | 160 MB |
| `{env="production"}` | 6h | 0.28 s | 0.70 s / 16 | 0.71 s / 16 | 22 ms / 0 | 0.12 s / 0 | 711 MB |
| `{level="info"}` | 6h | 0.23 s | 0.48 s / 16 | 0.49 s / 16 | 16 ms / 0 | 0.12 s / 0 | 1137 MB |
| `{service_name="cache-redis"}` | 24h | 0.02 s | 0.00 s / 0 | 0.00 s / 0 | 1 ms / 0 | 0.01 s / 0 | 1137 MB |
| `{env="production"}` | 24h | 0.24 s | 0.05 s / 0 | 0.09 s / 0 | 1 ms / 0 | 0.12 s / 0 | 1304 MB |
| `{level="info"}` | 24h | 0.20 s | 0.04 s / 0 | 0.06 s / 0 | 1 ms / 0 | 0.10 s / 0 | 1596 MB |

[//]: # (scenario:patterns-chunks:end)

After Loki's first step, every pattern in these answers has the same samples and counts as Loki's with `-patterns-full-range=false`,
on main and on the change; the samples before it are where Loki's retention began, which follows when its ingester
pruned during the bulk push (registry case `drilldown/patterns-retention-edge`). The change shows its effect where
clusters are born at different times: a recorded Loki answer over eight pods born between 5h50m and 50m before the end
is matched sample for sample by the state trained 6h back and cut into one-hour chunks, and not by a state trained from
the retention alone or without the chunks.

## Logs Drilldown: patterns over 24 hours after a restart

A user opens the patterns of a service in Logs Drilldown over 24 hours just after the proxy restarted. The history
windows are in the disk cache; the change reads and decodes them in parallel
([patterns](patterns.md)). The change is meant to leave the answer and the requests
to VictoriaLogs as they were; the totals over all requests of a run differ slightly between the builds.

There is **no like-for-like Loki figure**: the first two runs have no Loki, and on the stack Loki held a shorter history
and answers patterns from its ingester.

[//]: # (scenario:patterns-restart:start)

Measured 2026-11-29 for [#1887](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1887) (merged as `2ec9e736a`). Main `9e53785c2`, change `9be2789b0`. Stack: host harness: each proxy a host process with a disk cache, GOMAXPROCS=4, GOMEMLIMIT=2GiB; in-process VictoriaLogs v1.54.0; no Loki. Data: 540,000 JSON rows over 25 hours, 6 services with 3 pods each.

| state | build | patterns requests | patterns median | patterns slowest | logs panel of the same page, median | VL calls of the patterns requests |
| --- | --- | --- | --- | --- | --- | --- |
| restart, warm page cache | main | 8 | 196 ms | 208 ms | 7.0 ms | 0 |
| restart, warm page cache | change | 8 | 120 ms | 137 ms | 7.6 ms | 0 |
| restart, cold page cache | main | 8 | 243 ms | 247 ms | 29.5 ms | 0 |
| restart, cold page cache | change | 8 | 144 ms | 160 ms | 21.8 ms | 0 |

Requests answered 200: 864 of 864. VictoriaLogs calls over all requests: main 1,133, change 1,141.

[//]: # (scenario:patterns-restart:end)

Four clients at once after a restart, each on its own service. The patterns request is faster; the tail of the other
requests of the same page is slower:

[//]: # (scenario:patterns-load:start)

Measured 2026-11-29 for [#1887](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1887) (merged as `2ec9e736a`). Main `9e53785c2`, change `9be2789b0`. Stack: host harness: each proxy a host process with a disk cache, GOMAXPROCS=4, GOMEMLIMIT=2GiB; in-process VictoriaLogs v1.54.0; no Loki. Data: 540,000 JSON rows over 25 hours, 6 services with 3 pods each.

| build | patterns requests | patterns p50 / p95 | other requests of the logs page, p50 / p95 / p99 | all other requests, p50 / p95 / p99 |
| --- | --- | --- | --- | --- |
| main | 24 | 188 / 210 ms, slowest 238 ms | 2.2 / 21.9 / 27.4 ms | 25.6 / 808 / 1009 ms |
| change | 24 | 127 / 153 ms, slowest 161 ms | 2.3 / 29.6 / 42.6 ms | 28.4 / 810 / 999 ms |

[//]: # (scenario:patterns-load:end)

On the real stack the generator writes far fewer lines, the history windows are small, and the two builds take about
the same time. This run needed a larger disk cache than the stack's test profile, which does not keep 24-hour history
windows (the same on main). A "refresh" is the request repeated with a later window. Loki was not restarted, and its
answer differs from the proxy's.

[//]: # (scenario:patterns-stack:start)

Measured 2026-11-29 for [#1887](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1887) (merged as `2ec9e736a`). Main `9e53785c2`. Stack: local visual stack: VictoriaLogs 24 hours, Loki the last 1.5 hours; both proxies restarted with -disk-cache-max-bytes=1GiB -disk-cache-max-buffer-bytes=64MiB.

| 24h patterns request, median | main | change | Loki (shorter history) |
| --- | --- | --- | --- |
| after restart | 101.6 ms (6 requests); 1-11 VL calls | 99.2 ms (6 requests); 1-11 VL calls | 9.9 ms (6 requests) |
| refresh | 95.8 ms (6 requests); 1-7 VL calls | 95.7 ms (6 requests); 1-7 VL calls | - |

Timed requests where main and the change returned the same bytes: 12 of 12.

[//]: # (scenario:patterns-stack:end)

## Logs Drilldown: patterns on a replica that does not hold the state

A user opens the patterns of a service in Logs Drilldown and the request lands on a replica that does not hold the
selector's pattern state. That replica forwards the request to the replica that holds it (the state's owner in the
peer ring). Before the change it waited for the owner's whole answer, up to 30 s, then for the next replica's, up to
30 s more, and only then answered itself. Now it forwards once: an owner without a state replies at once, and the
replica answers from the range's own lines with the owner's count of them. "VL calls" are the calls of every replica
for the request. The owner here is over capacity: its VictoriaLogs reads are delayed, the other replicas' are not.

There is **no Loki figure**: Loki answers patterns from its pattern ingesters.

[//]: # (scenario:patterns-owner-forward:start)

Measured 2026-12-01 for [#1943](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1943). Main `ce448423f`, change `66d0da8f7`. Stack: host harness: three proxy replicas as host processes in one peer ring (-peer-replication-factor 1 and 2), cold for every request; VictoriaLogs v1.54.0 in-process behind one counting reverse proxy that delays the VictoriaLogs reads of the state owner's replica only; each request asked on a replica that holds no state of the selector. Data: 32,400 generated lines over the last 3 hours: a 30,000-line selector (no state: -patterns-exact-max-lines=1000 -patterns-state-max-build-lines=0; a background build: -patterns-exact-max-lines=1000 alone, RF2 only) and a 2,400-line one (the owner builds its state on the request, default flags); the background-build rows ran on a second copy of the data generated later.

| scenario | replication | main | change |
| --- | --- | --- | --- |
| owner without a state, its VictoriaLogs reads 20 s slower | RF1 | 30.3-30.4 s; 8 VL calls | 20.6 s; 4 VL calls |
| owner without a state, its VictoriaLogs reads 20 s slower | RF2 | 30.3 s; 8 VL calls | 20.5-20.6 s; 4 VL calls |
| owner without a state, its VictoriaLogs reads 12 s slower | RF1 | 24.4 s; 4 VL calls | 12.6-12.7 s; 4 VL calls |
| owner without a state, its VictoriaLogs reads 12 s slower | RF2 | 24.3 s; 4 VL calls | 12.6-12.7 s; 4 VL calls |
| owner without a state (more lines than it builds from) | RF1 | 56-76 ms; 4 VL calls | 31-44 ms; 4 VL calls |
| owner without a state (more lines than it builds from) | RF2 | 33 ms; 4 VL calls | 24-30 ms; 4 VL calls |
| owner starts a background build of the state | RF2 | 26-30 ms; 8 VL calls | 23-28 ms; 8 VL calls |
| owner builds the state on the request | RF1 | 18-26 ms; 9 VL calls | 20-25 ms; 9 VL calls |
| owner builds the state on the request | RF2 | 17-21 ms; 9 VL calls | 16-20 ms; 9 VL calls |

Requests answered 200: 44 of 44. Scenarios where main and the change answered the same patterns: 9 of 9.

[//]: # (scenario:patterns-owner-forward:end)

## Logs Drilldown: patterns of an environment over 24 hours

A user opens Logs Drilldown on `env=production`, looks at the Patterns tab over the last hour and the last six hours,
then over the last 24 hours, and the page refreshes. Loki answers patterns from its pattern ingesters, which hold the
last three hours; the proxy, opted in with `-patterns-full-range=true`, charts the whole range: the patterns its state mined from the last
three hours, with the lines before them counted by VictoriaLogs in windows that are cached and shared with the peers.
Before the change the part before the state was counted in one VictoriaLogs read, which on a busy environment returned
more rows than `-patterns-max-counts-rows`: the chart showed only the last three hours and every request read the day
again. "after a cache flush" asks a proxy whose cached windows were flushed and whose pattern state was kept; "first ask"
is a proxy that has no pattern state for the selector yet, a path the change does not touch: its passes asked windows a
minute apart, so its main and change cells are not the same request and their times differ by the run, not the build.
Loki's lines are those of its three hours.

[//]: # (scenario:patterns-history-24h:start)

Measured 2026-12-02. Main `9e51b9139`, change `afdd02c2b`. Stack: local A/B stack (bench/ab/stack.py, loki-defaults profile): Loki 3.7.10 and VictoriaLogs v1.54.0 in a colima VM with 8 CPUs; each build a host process with the e2e stack's loki-vl-proxy-underscore flags, fresh for each pass, passes alternating main, change, main, change on the same windows. Data: 26h of the A/B seed ending 1796220960, 7.47M lines; DP2 `{env="production"}` at 1h, 6h, then 24h, 4 runs each, the window moving back 60 s a run (the A/B order); VL calls from X-Loki-VL-Backend-Calls.

| 24h patterns request | main | change | Loki |
| --- | --- | --- | --- |
| after the 1h and 6h pages (cold) | 2288-2803 ms; 2 VL calls; 99 patterns, 167,212 lines | 1843-2560 ms; 22 VL calls; 99 patterns, 1,427,871 lines | 453-633 ms; 96 patterns, 130,973-132,545 lines |
| window moved by 60 s | 1688-3143 ms; 2 VL calls; 99 patterns, 164,368-166,155 lines | 110-149 ms; 0 VL calls; 99 patterns, 1,425,027-1,426,814 lines | 326-487 ms; 96 patterns, 128,129-131,488 lines |
| after a cache flush (pattern state kept) | 1867-2050 ms; 2 VL calls; 98 patterns, 154,399 lines | 1545-2155 ms; 22 VL calls; 98 patterns, 1,426,724 lines | - |
| first ask on a fresh proxy | 2966-3062 ms; 28 VL calls; 393-395 patterns, 2,337,056-2,337,512 lines | 1838-2560 ms; 28 VL calls; 396-400 patterns, 2,337,208-2,337,219 lines | - |

Requests answered 200: 40 of 40.

[//]: # (scenario:patterns-history-24h:end)

## Why Loki lists more pods

Earlier text described the extra Loki pods as unexplained (also the release note of the index store, 2.395.0). The cause
is Loki's label values listing: without a matcher it returns every value of each index file overlapping the window, so
a window inside such a file gets that file's values whether or not they have a line in the window. The proxy answers
the exact window. This is the documented difference
[`profiles/label-endpoints-window-and-data`](https://github.com/ReliablyObserve/loki-vl-proxy/blob/main/conformance/registry/cases/profiles/label-endpoints-window-and-data.yaml).
In the data below, Loki's 24-hour listing has as many values as the whole data set:

[//]: # (scenario:loki-pods:start)

Measured 2026-11-29. Stack: local A/B stack: VictoriaLogs v1.54.0, Loki 3.7.10 with its own defaults, proxies as host processes. Data: the 26-hour seed of the label runs.

| `pod` values | Loki | VictoriaLogs |
| --- | --- | --- |
| 24h window | 351,130 | 323,597 |
| the whole data set | 351,130 | 351,130 |
| listed for the 24h window by one side only | 27,533 | 0 |

On the visual stack of 2026-11-29, a 6h window: Loki listed 323,558 values, the proxy 81,005.

[//]: # (scenario:loki-pods:end)

## Explore: metrics over `| unpack`

A user graphs logs shipped by an agent that packs labels into the line (Promtail's `pack` stage) in Grafana Explore or a
dashboard panel: `sum by (app) (bytes_over_time({…} | unpack [5m]))`, a count with a line filter after `| unpack`, or
a count that drops the lines the unpack rejects with `| __error__=""`. Loki counts the `_entry` the unpack replaces a
packed line with and fails the query when a line is not a JSON object. The change answers these as Loki does; main
counted the whole packed line and answered 200. Each figure is the first request of a new query (a never-matching
matcher makes every sample cold, for Loki's results cache too).

- The byte counts now equal Loki's; main's did not.
- The `topk` row differs from Loki on main and on the change alike. Its operand (the `bytes_over_time` row) equals Loki
  at every step on the change, and every step whose members differ holds an exact tie at the third place (checked at
  6h and 24h on VictoriaLogs v1.54.0): Loki and the proxy keep another of the tied series (open case
  `semantics/topk-per-step-membership-differs`).
- On 120 streams at 6h the byte counts, the filtered count and the `topk` row take more than twice Loki's time on main
  and on the change (and the plain count on VictoriaLogs v1.49.0); the change reads more per line for the exact
  answer. At 24h the change stays under twice Loki's time, and on 43,200 streams both builds are faster than Loki at
  every range.

[//]: # (scenario:unpack-metrics:start)

Measured 2026-11-30 for [#1770](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1770). Main `18ff57463`, change `8ee7c3cac`. Stack: local A/B stack: VictoriaLogs v1.54.0 and v1.49.0, Loki 3.7.10, proxies as host processes with -cache-ttl=5s. Data: two packed-line sets pushed alike to Loki and VictoriaLogs (row counts checked equal per service before the runs): 600,000 lines over 24 hours in 120 streams (5 apps, a new pod stream per app every hour), and 648,000 lines in 43,200 streams (5 apps and 3 levels, a new pod stream every 30 s); median of 9 cold requests, each with a never-matching matcher of its own so neither Loki nor the proxy serves it from a cache; the host ran other Go test suites (load average 3.5-8), so compare columns of one row.

| VictoriaLogs | query | range | main (median cold) | change (median cold) | Loki (median) | VL calls main / change | VL bytes main / change | same answer as Loki, main / change |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| v1.54.0, 120 streams | `sum by (app) (count_over_time({service_name="packed"} \| unpack [5m]))` | 6h | 68 ms | 84 ms | 42 ms | 1 / 1 | 197,517 / 197,577 | yes / yes |
| v1.54.0, 120 streams | `sum by (app) (bytes_over_time({service_name="packed"} \| unpack [5m]))` | 6h | 79 ms | 116 ms | 38 ms | 1 / 1 | 414,058 / 592,542 | no / yes |
| v1.54.0, 120 streams | `sum by (app) (count_over_time({service_name="packed"} \| unpack != "hello" [5m]))` | 6h | 65 ms | 102 ms | 27 ms | 1 / 1 | 186,554 / 372,900 | yes / yes |
| v1.54.0, 120 streams | `sum by (app) (bytes_rate({service_name="packed"} \| unpack [5m]))` | 6h | 74 ms | 111 ms | 34 ms | 1 / 1 | 414,058 / 592,542 | no / yes |
| v1.54.0, 120 streams | `topk(3, sum by (app) (bytes_over_time({service_name="packed"} \| unpack [5m])))` | 6h | 76 ms | 109 ms | 34 ms | 1 / 1 | 414,058 / 592,542 | no / no |
| v1.54.0, 120 streams | `sum by (app) (count_over_time({service_name="packed"} \| unpack [5m]))` | 24h | 54 ms | 69 ms | 75 ms | 1 / 1 | 129,927 / 129,987 | yes / yes |
| v1.54.0, 120 streams | `sum by (app) (bytes_over_time({service_name="packed"} \| unpack [5m]))` | 24h | 71 ms | 94 ms | 72 ms | 1 / 1 | 274,257 / 396,972 | no / yes |
| v1.54.0, 120 streams | `sum by (app) (count_over_time({service_name="packed"} \| unpack != "hello" [5m]))` | 24h | 58 ms | 84 ms | 51 ms | 1 / 1 | 129,927 / 252,642 | yes / yes |
| v1.54.0, 120 streams | `sum by (app) (bytes_rate({service_name="packed"} \| unpack [5m]))` | 24h | 65 ms | 92 ms | 67 ms | 1 / 1 | 274,257 / 396,972 | no / yes |
| v1.54.0, 120 streams | `topk(3, sum by (app) (bytes_over_time({service_name="packed"} \| unpack [5m])))` | 24h | 69 ms | 95 ms | 72 ms | 1 / 1 | 274,257 / 396,972 | no / no |
| v1.49.0, 120 streams | `sum by (app) (count_over_time({service_name="packed"} \| unpack [5m]))` | 6h | 79 ms | 93 ms | 25 ms | 1 / 1 | 197,517 / 197,577 | yes / yes |
| v1.49.0, 120 streams | `sum by (app) (bytes_over_time({service_name="packed"} \| unpack [5m]))` | 6h | 104 ms | 156 ms | 28 ms | 1 / 1 | 414,058 / 592,542 | no / yes |
| v1.49.0, 120 streams | `sum by (app) (count_over_time({service_name="packed"} \| unpack != "hello" [5m]))` | 6h | 88 ms | 138 ms | 23 ms | 1 / 1 | 186,554 / 372,900 | yes / yes |
| v1.49.0, 120 streams | `sum by (app) (bytes_rate({service_name="packed"} \| unpack [5m]))` | 6h | 93 ms | 138 ms | 27 ms | 1 / 1 | 414,058 / 592,542 | no / yes |
| v1.49.0, 120 streams | `topk(3, sum by (app) (bytes_over_time({service_name="packed"} \| unpack [5m])))` | 6h | 86 ms | 125 ms | 24 ms | 1 / 1 | 414,058 / 592,542 | no / no |
| v1.49.0, 120 streams | `sum by (app) (count_over_time({service_name="packed"} \| unpack [5m]))` | 24h | 81 ms | 95 ms | 108 ms | 1 / 1 | 129,927 / 129,987 | yes / yes |
| v1.49.0, 120 streams | `sum by (app) (bytes_over_time({service_name="packed"} \| unpack [5m]))` | 24h | 82 ms | 117 ms | 97 ms | 1 / 1 | 274,257 / 396,972 | no / yes |
| v1.49.0, 120 streams | `sum by (app) (count_over_time({service_name="packed"} \| unpack != "hello" [5m]))` | 24h | 68 ms | 101 ms | 74 ms | 1 / 1 | 129,927 / 252,642 | yes / yes |
| v1.49.0, 120 streams | `sum by (app) (bytes_rate({service_name="packed"} \| unpack [5m]))` | 24h | 77 ms | 108 ms | 93 ms | 1 / 1 | 274,257 / 396,972 | no / yes |
| v1.49.0, 120 streams | `topk(3, sum by (app) (bytes_over_time({service_name="packed"} \| unpack [5m])))` | 24h | 86 ms | 119 ms | 102 ms | 1 / 1 | 274,257 / 396,972 | no / no |
| v1.54.0, 43,200 streams | `sum by (app) (count_over_time({service_name="packed2"} \| unpack [5m]))` | 6h | 29 ms | 37 ms | 83 ms | 1 / 1 | 66,180 / 66,240 | yes / yes |
| v1.54.0, 43,200 streams | `sum by (app) (bytes_over_time({service_name="packed2"} \| unpack [5m]))` | 6h | 34 ms | 35 ms | 70 ms | 1 / 1 | 139,672 / 202,190 | no / yes |
| v1.54.0, 43,200 streams | `sum by (app) (count_over_time({service_name="packed2"} \| unpack != "hello" [5m]))` | 6h | 30 ms | 34 ms | 67 ms | 1 / 1 | 66,079 / 128,512 | yes / yes |
| v1.54.0, 43,200 streams | `sum by (app) (bytes_rate({service_name="packed2"} \| unpack [5m]))` | 6h | 37 ms | 38 ms | 81 ms | 1 / 1 | 139,672 / 202,190 | no / yes |
| v1.54.0, 43,200 streams | `topk(3, sum by (app) (bytes_over_time({service_name="packed2"} \| unpack [5m])))` | 6h | 43 ms | 47 ms | 91 ms | 1 / 1 | 139,672 / 202,190 | no / no |
| v1.54.0, 43,200 streams | `sum by (app) (count_over_time({service_name="packed2"} \| unpack [5m]))` | 24h | 102 ms | 119 ms | 262 ms | 1 / 1 | 129,927 / 129,987 | yes / yes |
| v1.54.0, 43,200 streams | `sum by (app) (bytes_over_time({service_name="packed2"} \| unpack [5m]))` | 24h | 104 ms | 118 ms | 248 ms | 1 / 1 | 274,257 / 396,972 | no / yes |
| v1.54.0, 43,200 streams | `sum by (app) (count_over_time({service_name="packed2"} \| unpack != "hello" [5m]))` | 24h | 103 ms | 112 ms | 236 ms | 1 / 1 | 129,927 / 252,642 | yes / yes |
| v1.54.0, 43,200 streams | `sum by (app) (bytes_rate({service_name="packed2"} \| unpack [5m]))` | 24h | 114 ms | 127 ms | 267 ms | 1 / 1 | 274,257 / 396,972 | no / yes |
| v1.54.0, 43,200 streams | `topk(3, sum by (app) (bytes_over_time({service_name="packed2"} \| unpack [5m])))` | 24h | 113 ms | 129 ms | 269 ms | 1 / 1 | 274,257 / 396,972 | no / no |
| v1.49.0, 43,200 streams | `sum by (app) (count_over_time({service_name="packed2"} \| unpack [5m]))` | 6h | 27 ms | 29 ms | 77 ms | 1 / 1 | 66,180 / 66,240 | yes / yes |
| v1.49.0, 43,200 streams | `sum by (app) (bytes_over_time({service_name="packed2"} \| unpack [5m]))` | 6h | 30 ms | 34 ms | 80 ms | 1 / 1 | 139,672 / 202,190 | no / yes |
| v1.49.0, 43,200 streams | `sum by (app) (count_over_time({service_name="packed2"} \| unpack != "hello" [5m]))` | 6h | 37 ms | 39 ms | 96 ms | 1 / 1 | 66,079 / 128,512 | yes / yes |
| v1.49.0, 43,200 streams | `sum by (app) (bytes_rate({service_name="packed2"} \| unpack [5m]))` | 6h | 34 ms | 45 ms | 101 ms | 1 / 1 | 139,672 / 202,190 | no / yes |
| v1.49.0, 43,200 streams | `topk(3, sum by (app) (bytes_over_time({service_name="packed2"} \| unpack [5m])))` | 6h | 37 ms | 42 ms | 96 ms | 1 / 1 | 139,672 / 202,190 | no / no |
| v1.49.0, 43,200 streams | `sum by (app) (count_over_time({service_name="packed2"} \| unpack [5m]))` | 24h | 100 ms | 112 ms | 299 ms | 1 / 1 | 129,927 / 129,987 | yes / yes |
| v1.49.0, 43,200 streams | `sum by (app) (bytes_over_time({service_name="packed2"} \| unpack [5m]))` | 24h | 102 ms | 118 ms | 296 ms | 1 / 1 | 274,257 / 396,972 | no / yes |
| v1.49.0, 43,200 streams | `sum by (app) (count_over_time({service_name="packed2"} \| unpack != "hello" [5m]))` | 24h | 99 ms | 112 ms | 278 ms | 1 / 1 | 129,927 / 252,642 | yes / yes |
| v1.49.0, 43,200 streams | `sum by (app) (bytes_rate({service_name="packed2"} \| unpack [5m]))` | 24h | 107 ms | 118 ms | 297 ms | 1 / 1 | 274,257 / 396,972 | no / yes |
| v1.49.0, 43,200 streams | `topk(3, sum by (app) (bytes_over_time({service_name="packed2"} \| unpack [5m])))` | 24h | 105 ms | 117 ms | 290 ms | 1 / 1 | 274,257 / 396,972 | no / no |

[//]: # (scenario:unpack-metrics:end)

## Explore: `topk` over a parser at Grafana's step on a short range

A user opens Grafana Explore on a fixed 80-second range and graphs the busiest client addresses of a reverse proxy's
access lines: ``topk(20, sum by (client_ip) (count_over_time({app="edge-gateway"} | regexp `…` [1h])))``. Grafana's
step follows the range, about 50 ms here, while the window stays one hour, so the proxy's read is about 74,000
buckets per series (issue #1795). The proxy ranks such a query per step from the window's grids, and when a read at
the requested step still passes one of its own bounds it answers at the closest step that fits, with Loki's
`warnings` (`-range-metric-step-mode`, default `adaptive`; `floor` with `-range-metric-min-step` raises every finer
step).

- Each fine-step answer equals Loki's at every step checked. Loki itself refuses the 5,000-address query at 50 ms and
  53 ms (its answer passes its 100 MiB response size), so those rows are checked against Loki's instant answers.
- The 1 MiB rows reproduce the issue's `ResourceExhausted` failure on less data: v2.366.0 fails where main answers.

[//]: # (scenario:issues-1795-1821:start)

Measured 2026-12-01 on main `ce448423f`; earlier builds: the releases v2.366.0 (the version the issues were opened on) and v2.396.0 (the version of #1821's update). Stack: local stack in one VM: Loki 3.7.10, VictoriaLogs v1.54.0 (a storage node and a select node in front of it), Grafana 13.3.1 with Logs Drilldown 3.2.0; three proxy replicas per build as host processes with disk caches and the peer cache, behind one load balancer; for the #1821 rows a shim in front of VictoriaLogs delays every call by 4 s or 1.6 s; -backend-max-concurrent-heavy-queries=4, -backend-max-buffered-response-bytes=128 MiB unless the row names a 1 MiB bound (a scaled reproduction of the issue's 128 MiB failure on less data). Data: the same lines written to Loki and VictoriaLogs and arriving every second: 40 services over 6 hours; one busy selector `{cluster="c1", namespace="ns1", container="ingress"}` with 40 stored attributes per line (structured metadata in Loki) over 3.5 hours, 30 lines a second; combined-format access lines of `app="edge-gateway-z"` over 70 minutes, 150 lines a second, client addresses drawn from 5,000 with a Zipf skew. #1795 rows: an 80 s range ending 40 s before the run; a fine-step answer is checked against Loki's range answer at the same step where Loki answers it, else against Loki's instant answer at 27 sampled steps (Loki refuses the 5,000-address query at 50 ms and 53 ms itself: its answer passes its 100 MiB response size); with the 1 MiB bound the adjusted answers are checked against Loki at the effective step. #1821 rows: requests through Grafana's datasource resources with the Drilldown header, sent together as a page sends them: a 15m round, a 3h round right after it (the range change), and the 3h round again 40 s later; pages: real Chromium, a 15m visit, then 3h, then 3h again about 2 minutes later, one run each on a shared host; the page rows were measured the same day on main b817597fd (before #1917 and #1925, which change the label request line and label cache keys only) on an earlier load of the same data set.

| query (80 s fixed range) | step sent | build | answer | time | VL calls | points equal to Loki |
| --- | --- | --- | --- | --- | --- | --- |
| the issue's query, 5,000 client addresses | 50ms | main | 200, 20 series | 0.42 s | 19 | 27 of 27 |
| the issue's query, 5,000 client addresses | 53ms | main | 200, 20 series | 0.28 s | 4 | 27 of 27 |
| the issue's query, 5,000 client addresses | 1s | main | 200, 20 series | 0.97 s | 6 | 27 of 27 |
| the same, addresses 10.10-10.19 only (about 200) | 50ms | v2.366.0, 1 MiB bound | 500: rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (1048577 vs. 1048576) | 0.20 s | 17 | - |
| the same, addresses 10.10-10.19 only (about 200) | 53ms | v2.366.0, 1 MiB bound | 500: rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (1048577 vs. 1048576) | 0.090 s | 2 | - |
| the same, addresses 10.10-10.19 only (about 200) | 1s | v2.366.0, 1 MiB bound | 200, 21 series | 0.11 s | 2 | 81 of 81 |
| the same, addresses 10.10-10.19 only (about 200) | 50ms | main, 1 MiB bound | 200, 21 series | 0.13 s | 19 | 1601 of 1601 |
| the same, addresses 10.10-10.19 only (about 200) | 53ms | main, 1 MiB bound | 200, 21 series | 0.12 s | 4 | 1510 of 1510 |
| the same, addresses 10.10-10.19 only (about 200) | 1s | main, 1 MiB bound | 200, 21 series | 0.090 s | 2 | 81 of 81 |
| the same, addresses 10.10-10.19 only (about 200) | 50ms | main | 200, 21 series | 0.090 s | 4 | 1601 of 1601 |
| the same, addresses 10.10-10.19 only (about 200) | 53ms | main | 200, 21 series | 0.070 s | 3 | 1511 of 1511 |
| the same, addresses 10.10-10.19 only (about 200) | 1s | main | 200, 21 series | 0.050 s | 1 | 81 of 81 |
| `sum by (peer_ip) (sum_over_time(… \| regexp … \| unwrap size [1h]))` | 50ms | main, 1 MiB bound | 200, 20 series, step 50ms → 400ms: step raised from 50ms to 400ms to fit the query limits | 1.00 s | 2 | 4020 of 4020 |
| `sum by (peer_ip) (sum_over_time(… \| regexp … \| unwrap size [1h]))` | 53ms | main, 1 MiB bound | 200, 20 series, step 53ms → 360ms: step raised from 53ms to 360ms to fit the query limits | 0.72 s | 2 | 4440 of 4440 |
| `sum by (peer_ip) (sum_over_time(… \| regexp … \| unwrap size [1h]))` | 1s | main, 1 MiB bound | 200, 20 series | 0.38 s | 1 | 1620 of 1620 |
| the issue's query, `-range-metric-step-mode=floor -range-metric-min-step=1s` | 53ms | main, floor 1s | 200, 20 series, step 53ms → 1s7ms: step raised from 53ms to 1s7ms, the minimum step of range metric queries | 0.21 s | 19 | 80 of 80 |

[//]: # (scenario:issues-1795-1821:end)

## Logs Drilldown after a time range change when VictoriaLogs is slow

A user moves Logs Drilldown's time picker from the default 15 minutes to 3 hours on a busy service and opens its
pages (issue #1821). Every request of the new window misses the caches. Here every VictoriaLogs call is delayed by
4 s or 1.6 s, so the time of a request is about its rounds of calls.

- On main no request reads without a time range, the Drilldown count over `| json | logfmt` reads no parser, the
  patterns read keeps only the fields mining reads, `/labels` reads its uncached buckets in two rounds and
  `/label/pod/values` in four; `/labels`, label values, `detected_labels`, `detected_fields` and `index/stats`
  repeated 40 s later answer within about a second from the last answer of the same view (`/patterns` and the count
  read VictoriaLogs again).
- These rounds were measured before a window of a new length could use a shorter range's answer: on main they waited
  for every round. A list request of the 3-hour window now answers within the budget from the 15-minute answer, marked
  partial ([A new time range](#a-new-time-range)).

[//]: # (scenario:issues-1821:start)

Measured 2026-12-01 on main `ce448423f`; earlier builds: the releases v2.366.0 (the version the issues were opened on) and v2.396.0 (the version of #1821's update). Stack: local stack in one VM: Loki 3.7.10, VictoriaLogs v1.54.0 (a storage node and a select node in front of it), Grafana 13.3.1 with Logs Drilldown 3.2.0; three proxy replicas per build as host processes with disk caches and the peer cache, behind one load balancer; for the #1821 rows a shim in front of VictoriaLogs delays every call by 4 s or 1.6 s; -backend-max-concurrent-heavy-queries=4, -backend-max-buffered-response-bytes=128 MiB unless the row names a 1 MiB bound (a scaled reproduction of the issue's 128 MiB failure on less data). Data: the same lines written to Loki and VictoriaLogs and arriving every second: 40 services over 6 hours; one busy selector `{cluster="c1", namespace="ns1", container="ingress"}` with 40 stored attributes per line (structured metadata in Loki) over 3.5 hours, 30 lines a second; combined-format access lines of `app="edge-gateway-z"` over 70 minutes, 150 lines a second, client addresses drawn from 5,000 with a Zipf skew. #1795 rows: an 80 s range ending 40 s before the run; a fine-step answer is checked against Loki's range answer at the same step where Loki answers it, else against Loki's instant answer at 27 sampled steps (Loki refuses the 5,000-address query at 50 ms and 53 ms itself: its answer passes its 100 MiB response size); with the 1 MiB bound the adjusted answers are checked against Loki at the effective step. #1821 rows: requests through Grafana's datasource resources with the Drilldown header, sent together as a page sends them: a 15m round, a 3h round right after it (the range change), and the 3h round again 40 s later; pages: real Chromium, a 15m visit, then 3h, then 3h again about 2 minutes later, one run each on a shared host; the page rows were measured the same day on main b817597fd (before #1917 and #1925, which change the label request line and label cache keys only) on an earlier load of the same data set.

| request, every VictoriaLogs call delayed 4 s | v2.366.0: 15m / 3h after it / 3h 40 s later | v2.396.0: 15m / 3h after it / 3h 40 s later | main: 15m / 3h after it / 3h 40 s later |
| --- | --- | --- | --- |
| `labels` | 8.07 / 20.04 / 8.03 s | 8.05 / 16.04 / 8.13 s | 8.05 / 8.04 / 1.03 s |
| `labels {sel}` | 8.07 / 20.04 / 8.12 s | 8.04 / 16.04 / 8.13 s | 8.05 / 8.04 / 1.03 s |
| `label/pod/values` | 16.08 / 36.06 / 16.04 s | 16.06 / 36.06 / 24.05 s | 12.06 / 16.05 / 1.03 s |
| `detected_labels` | 12.10 / 12.08 / 0.010 s | 12.06 / 12.09 / 12.08 s | 8.09 / 8.07 / 0.030 s |
| `detected_fields` | 4.10 / 4.06 / 0.000 s | 4.07 / 4.07 / 4.06 s | 4.08 / 4.07 / 0.030 s |
| `index/stats` | 4.06 / 4.01 / 4.02 s | 4.03 / 4.03 / 4.01 s | 4.05 / 4.02 / 1.02 s |
| `patterns` | 8.13 / 16.55 / 4.04 s | 8.10 / 16.59 / 4.03 s | 8.13 / 16.52 / 4.04 s |
| `instant json\|logfmt count` | 8.12 / 8.08 / 8.06 s | 4.04 / 4.03 / 4.02 s | 4.04 / 4.01 / 4.03 s |

| request, every VictoriaLogs call delayed 1.6 s | v2.366.0: 15m / 3h after it / 3h 40 s later | main: 15m / 3h after it / 3h 40 s later |
| --- | --- | --- |
| `labels` | 3.26 / 6.45 / 4.82 s | 3.25 / 3.23 / 1.03 s |
| `labels {sel}` | 3.26 / 6.45 / 3.32 s | 3.25 / 3.23 / 1.03 s |
| `label/pod/values` | 6.47 / 12.88 / 9.65 s | 4.86 / 6.46 / 1.03 s |
| `detected_labels` | 4.89 / 4.90 / 4.86 s | 3.29 / 3.28 / 0.010 s |
| `detected_fields` | 1.71 / 1.68 / 1.66 s | 1.66 / 1.66 / 0.030 s |
| `index/stats` | 1.65 / 1.62 / 1.62 s | 1.64 / 1.61 / 1.03 s |
| `patterns` | 3.32 / 7.16 / 1.63 s | 3.33 / 6.89 / 1.64 s |
| `instant json\|logfmt count` | 3.33 / 3.29 / 3.27 s | 1.64 / 1.61 / 1.64 s |

| Logs Drilldown page, 4 s per call (first chart / complete) | v2.366.0, 3h after 15m | v2.366.0, 3h again | v2.396.0, 3h after 15m | v2.396.0, 3h again | main, 3h after 15m | main, 3h again |
| --- | --- | --- | --- | --- | --- | --- |
| landing | 17.6 / 69.8 s | 13.8 / 58.0 s | 23.5 / 67.6 s | 14.0 / 58.6 s | 17.6 / 65.4 s | 6.3 / 46.3 s |
| service-logs | 9.3 / 13.2 s | 10.1 / 10.5 s | 10.1 / 13.9 s | 11.1 / 12.0 s | 5.2 / 9.3 s | 5.2 / 9.3 s |
| service-labels | 5.5 / 9.6 s | 6.1 / 11.1 s | 6.0 / 10.8 s | 18.1 / 22.1 s | 5.2 / 9.3 s | 5.2 / 9.3 s |
| service-fields | 5.3 / 37.7 s | 6.4 / 39.0 s | 6.2 / 38.6 s | 6.3 / 38.8 s | 5.3 / 37.5 s | 5.2 / 37.3 s |
| service-patterns | - / 13.7 s | - / 11.1 s | - / 10.2 s | - / 10.8 s | - / 9.4 s | - / 9.3 s |

[//]: # (scenario:issues-1821:end)

## Explore: logs volume of a logfmt query with an exact filter

A user opens Grafana Explore on `{app="pay-demo",env="production"} | logfmt | table="orders"`. Grafana adds the logs
volume, `sum by (level, detected_level) (count_over_time(<query> | drop __error__, __error_details__ [step]))` (query J
below, at a 10 s step), and a level count without the drop is the same read (query K, `sum by (detected_level)`, at a
60 s step). The selector holds a line with an escaped quote, which Loki's logfmt parser and VictoriaLogs' unpack read
differently, so these metrics go to the proxy's raw-row evaluator. On main that read held every row of the selector;
the change reads only the rows the filter `table="orders"` can let through (registry case
`semantics/parsed-value-restriction`), with the same answer.

- Ask: the first request of a window (cold), the same request again (repeat), another value over the same selector and
  window (other value), and the window moved by a minute (refresh). VictoriaLogs calls are the request's own, read from
  `X-Loki-VL-Backend-Calls`.
- The change adds one `field_names` call on a window it has not listed; another value or aggregation over a listed
  window reuses the listing.
- With a lower raw-row byte limit, main answers Loki's `ResourceExhausted` error where the change answers Loki's
  series. A value whose own rows pass the limit (the other value here) answered that error on both builds of #1964;
  since #2040 the raw-row evaluator reads such a window in time chunks and answers Loki's series (the second set of
  tables).
- The cold request of both queries stays above twice Loki's time on the change; it is faster than main.
- Loki answers a repeat and a refresh from its results cache; the proxies keep no answer for query J at this step.

[//]: # (scenario:parsed-value-restriction:start)

Measured 2026-12-02 for [#1964](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1964). Main `2a0b07680`, change `0f83d7854`. Stack: local stacks on one VM, one at a time: VictoriaLogs v1.54.0, Loki 3.7.10, both builds as host processes with the e2e stack proxy's flags and -debug-vl-calls-header (VictoriaLogs calls read from X-Loki-VL-Backend-Calls); the 2 MiB rows ran on the visual-proof stack with that flag added to both builds. Data: 120,000 logfmt lines over one hour in three streams, pushed alike to Loki and VictoriaLogs (counts checked equal): 1 line in 500 holds an escaped quote, which sends a metric with a filter after `| logfmt` to the raw-row evaluator, 1 in 40 has `table=orders`, 1 in 25 a stack trace with \n and \t; one sample per cell, on a host running other test suites; the load rows are 30 requests over distinct windows per round, with VictoriaLogs CPU seconds read from its /metrics.

| query | ask | main | change | Loki | VL calls main / change | same answer as Loki, main / change |
| --- | --- | --- | --- | --- | --- | --- |
| J | cold | 0.48 s | 0.17 s | 0.047 s | 20 / 21 | yes / yes |
| J | repeat | 0.43 s | 0.16 s | 0.002 s | 4 / 4 | yes / yes |
| J | other value | 0.44 s | 0.24 s | 0.051 s | 4 / 4 | yes / yes |
| J | refresh +60s | 0.43 s | 0.17 s | 0.005 s | 4 / 5 | yes / yes |
| K | cold | 0.39 s | 0.11 s | 0.047 s | 5 / 6 | yes / yes |
| K | repeat | 0.000 s | 0.000 s | 0.002 s | 0 / 0 | yes / yes |
| K | other value | 0.42 s | 0.18 s | 0.051 s | 5 / 5 | yes / yes |
| K | refresh +60s | 0.38 s | 0.12 s | 0.005 s | 5 / 6 | yes / yes |

With `-ordered-json-metric-max-bytes=2097152` on both builds:

| query | ask | main status | change status | same answer as Loki, main / change |
| --- | --- | --- | --- | --- |
| J | cold | 500 | 200 | no (500) / yes |
| J | repeat | 500 | 200 | no (500) / yes |
| J | other value | 500 | 500 | no (500) / no (500) |
| J | refresh +60s | 500 | 200 | no (500) / yes |
| K | cold | 500 | 200 | no (500) / yes |
| K | repeat | 500 | 200 | no (500) / yes |
| K | other value | 500 | 500 | no (500) / no (500) |
| K | refresh +60s | 500 | 200 | no (500) / yes |

The same asks with the raw-row evaluator that reads a window past its read bounds in time chunks. Measured 2026-12-05 for [#2040](https://github.com/ReliablyObserve/loki-vl-proxy/pull/2040). Main `748765a4`, change `6c7524d8`. Stack: local stack on one VM: VictoriaLogs v1.54.0, Loki 3.7.10, both builds as host processes with default flags and -debug-vl-calls-header (VictoriaLogs calls read from X-Loki-VL-Backend-Calls). Data: 120,000 logfmt lines over one hour in three streams, pushed alike to Loki and VictoriaLogs (counts checked equal): 1 line in 500 holds an escaped quote, which sends a metric with a filter after `| logfmt` to the raw-row evaluator, 1 in 40 has `table=orders`, 1 in 2 `table=payments` (the other value), 1 in 25 a stack trace with \n and \t; one sample per cell, on a host running other test suites.

| query | ask | limits | status main / change | main / change / Loki | VL calls main / change | same answer as Loki, main / change |
| --- | --- | --- | --- | --- | --- | --- |
| J | cold | default limits | 200 / 200 | 0.094 / 0.10 / 0.089 s | 21 / 21 | yes / yes |
| J | repeat | default limits | 200 / 200 | 0.002 / 0.001 / 0.088 s | 0 / 0 | yes / yes |
| J | other value | default limits | 200 / 200 | 0.32 / 0.32 / 0.11 s | 4 / 4 | yes / yes |
| J | refresh +60s | default limits | 200 / 200 | 0.068 / 0.069 / 0.088 s | 5 / 5 | yes / yes |
| K | cold | default limits | 200 / 200 | 0.071 / 0.071 / 0.076 s | 22 / 22 | yes / yes |
| K | repeat | default limits | 200 / 200 | 0.001 / 0.002 / 0.075 s | 0 / 0 | yes / yes |
| K | other value | default limits | 200 / 200 | 0.29 / 0.29 / 0.10 s | 5 / 5 | yes / yes |
| K | refresh +60s | default limits | 200 / 200 | 0.056 / 0.057 / 0.077 s | 6 / 6 | yes / yes |
| J | cold | -ordered-json-metric-max-bytes=2097152 | 200 / 200 | 0.085 / 0.095 / 0.089 s | 21 / 21 | yes / yes |
| J | repeat | -ordered-json-metric-max-bytes=2097152 | 200 / 200 | 0.001 / 0.001 / 0.088 s | 0 / 0 | yes / yes |
| J | other value | -ordered-json-metric-max-bytes=2097152 | 500 / 200 | 0.080 / 0.23 / 0.11 s | 4 / 37 | no (500) / yes |
| J | refresh +60s | -ordered-json-metric-max-bytes=2097152 | 200 / 200 | 0.077 / 0.069 / 0.088 s | 5 / 5 | yes / yes |
| K | cold | -ordered-json-metric-max-bytes=2097152 | 200 / 200 | 0.078 / 0.065 / 0.076 s | 22 / 22 | yes / yes |
| K | repeat | -ordered-json-metric-max-bytes=2097152 | 200 / 200 | 0.002 / 0.002 / 0.075 s | 0 / 0 | yes / yes |
| K | other value | -ordered-json-metric-max-bytes=2097152 | 500 / 200 | 0.048 / 0.21 / 0.10 s | 5 / 39 | no (500) / yes |
| K | refresh +60s | -ordered-json-metric-max-bytes=2097152 | 200 / 200 | 0.062 / 0.051 / 0.077 s | 6 / 6 | yes / yes |

Load, query J over distinct windows (no cache reuse), one round per line:

| round | requests main / change | p50 main / change | VictoriaLogs CPU main / change | VL calls main / change | not 200 main / change |
| --- | --- | --- | --- | --- | --- |
| 1 | 30 / 30 | 0.33 / 0.14 s | 3.88 / 2.81 s | 79 / 100 | 0 / 0 |
| 2 | 30 / 30 | 0.26 / 0.12 s | 4.21 / 2.80 s | 73 / 94 | 0 / 0 |

[//]: # (scenario:parsed-value-restriction:end)

## Explore: a numeric filter after a parser, on a value Loki cannot convert

A user filters JSON or logfmt logs by a number, a duration or a size in Grafana Explore or a dashboard panel:
`| json | status >= 500`, `| logfmt | latency > 1s`. Loki compares the value as that kind. A value it cannot
convert (a word, a hexadecimal number, an integer under a duration filter) keeps the line marked with
`__error__="LabelFilterErr"`, and a metric query fails with Loki's 400 pipeline error unless the query drops the error
(`| __error__=""`). The change answers these as Loki does: VictoriaLogs marks those values in the query's own read,
and a metric query looks up the marked rows. Main dropped those lines and answered 200.

- The `status >= 1s` rows are a duration filter on integer statuses. Loki fails every line, so it answers 400, and so
  does the change. Main answered 200 with no data. The lookup of the marked rows adds VictoriaLogs calls to that answer.
- The rows with a clean number cost about as much as on main.
- The `latency > 1s` rows filter duration strings. VictoriaLogs checks every value's spelling against the duration's
  plain form, so the change reads them slower than main. Main was already slower than Loki on these rows (one stream
  of short lines, which Loki reads fast).
- The row with a `detected_level` filter is read without the marks: its query text would pass the 8 KiB the change
  allows the marked form. It costs the same as on main, and a value Loki fails to convert is still dropped there.

[//]: # (scenario:numeric-filter-errors:start)

Measured 2026-12-02. Main `da924783d`, change `ca6aa0aef`. Stack: local A/B stack (bench/ab/pr_smoke.py, kept after its last pass): VictoriaLogs v1.54.0, Loki 3.7.10 in the A/B's aligned profile (align_queries_with_step on, max_cache_freshness_per_query 0s), proxies as host processes with the stack's underscore-proxy flags without step alignment and with -debug-vl-calls-header (every answer was still compared with Loki's). Data: the log generator's 3.65-hour backfill that the per-PR A/B seeds (1,032,509 lines, Loki and VictoriaLogs counts checked equal), plus 108,000 JSON lines of a duration string (`latency`) over the last 3 hours, pushed alike to Loki and VictoriaLogs; median of 7 cold requests, each with a never-matching matcher of its own so neither Loki's nor the proxy's results cache serves it; a 400 is compared by status and error up to the series it names (Loki names a different failing series on each call); the host ran other test suites.

| query | range | main (median cold, status) | change (median cold, status) | Loki (median, status) | VL calls main / change | same answer as Loki, main / change |
| --- | --- | --- | --- | --- | --- | --- |
| `{service_name="api-gateway"} \| json \| status >= 500` | 1h | 31 ms (200) | 32 ms (200) | 57 ms (200) | 1 / 1 | yes / yes |
| `sum(count_over_time({service_name="api-gateway"} \| json \| status >= 500 [1m]))` | 1h | 13 ms (200) | 14 ms (200) | 24 ms (200) | 1 / 1 | yes / yes |
| `sum by (method) (rate({service_name="api-gateway"} \| json \| status >= 400 [5m]))` | 1h | 14 ms (200) | 16 ms (200) | 31 ms (200) | 1 / 1 | yes / yes |
| `sum(count_over_time({service_name="api-gateway"} \| json \| status >= 1s [1m]))` | 1h | 12 ms (200) | 20 ms (400) | 50 ms (400) | 1 / 5 | no / yes |
| `sum(count_over_time({service_name="api-gateway"} \| json \| status >= 1s \| __error__="" [1m]))` | 1h | 11 ms (200) | 15 ms (200) | 33 ms (200) | 1 / 1 | yes / yes |
| `{service_name="nfdur"} \| json \| latency > 1s` | 1h | 22 ms (200) | 26 ms (200) | 14 ms (200) | 1 / 1 | yes / yes |
| `sum(count_over_time({service_name="nfdur"} \| json \| latency > 1s [1m]))` | 1h | 17 ms (200) | 24 ms (200) | 10 ms (200) | 1 / 1 | yes / yes |
| `sum(count_over_time({service_name="api-gateway"} \| json \| status >= 500 \| detected_level="error" [1m]))` | 1h | 13 ms (200) | 14 ms (200) | 24 ms (200) | 1 / 1 | yes / yes |
| `{service_name="api-gateway"} \| json \| status >= 500` | 3h | 33 ms (200) | 33 ms (200) | 67 ms (200) | 1 / 1 | yes / yes |
| `sum(count_over_time({service_name="api-gateway"} \| json \| status >= 500 [1m]))` | 3h | 31 ms (200) | 34 ms (200) | 98 ms (200) | 1 / 1 | yes / yes |
| `sum by (method) (rate({service_name="api-gateway"} \| json \| status >= 400 [5m]))` | 3h | 35 ms (200) | 38 ms (200) | 115 ms (200) | 1 / 1 | yes / yes |
| `sum(count_over_time({service_name="api-gateway"} \| json \| status >= 1s [1m]))` | 3h | 39 ms (200) | 58 ms (400) | 66 ms (400) | 1 / 5 | no / yes |
| `sum(count_over_time({service_name="api-gateway"} \| json \| status >= 1s \| __error__="" [1m]))` | 3h | 31 ms (200) | 40 ms (200) | 143 ms (200) | 1 / 1 | yes / yes |
| `{service_name="nfdur"} \| json \| latency > 1s` | 3h | 23 ms (200) | 26 ms (200) | 14 ms (200) | 1 / 1 | yes / yes |
| `sum(count_over_time({service_name="nfdur"} \| json \| latency > 1s [1m]))` | 3h | 41 ms (200) | 59 ms (200) | 16 ms (200) | 1 / 1 | yes / yes |
| `sum(count_over_time({service_name="api-gateway"} \| json \| status >= 500 \| detected_level="error" [1m]))` | 3h | 32 ms (200) | 33 ms (200) | 104 ms (200) | 1 / 1 | yes / yes |

[//]: # (scenario:numeric-filter-errors:end)

## Label listing after rows are written late

A shipper delivers a backlog: rows arrive with timestamps hours back, into hours whose labels the proxy already cached.
A user opens the label browser in Grafana Explore, or an API client asks `/loki/api/v1/labels`, over the last 24
hours and must see the new labels, as on Loki. The proxy confirms its cached hours with one row count over the run of
hours; when that count changed it now finds the changed hours with one more count by UTC hour, where it used to halve
the run one count after another (registry decision `metadata-inventory-run-counts-by-hour`). The same happens on a
replica that loads buckets stored with older row counts.

- Ask: the first listing of the window (cold), the same listing again (repeat), the listing after rows were written
  into k of the 22 settled hours (refresh), and the listing once more (repeat after refresh). VictoriaLogs calls are the
  request's own, read from `X-Loki-VL-Backend-Calls`; "VL select calls while it ran and settled" is the change in the
  VictoriaLogs `/select/` request counters from just before the request until three seconds after it, so it includes
  background reads.
- With the shipped defaults the proxy waits 17 s after the late rows, past its freshness bounds, so the refresh reads
  VictoriaLogs; with the exact flags (`-metadata-max-staleness=0`) it waits 3 s.
- Answers are compared with Loki's `/labels` for the same selector and window.

[//]: # (scenario:labels-late-rows:start)

Measured 2026-12-02 for [#1988](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1988). Main `0263caa34`, change `2026f7883`. Stack: colima-lvp VM, one stack: VictoriaLogs v1.54.0, Loki 3.7.10, main and change as images; exact flags -metadata-max-staleness=0 -recent-tail-refresh-max-staleness=2s, shipped defaults otherwise. Data: 22 settled hours of one stream per run, one row per hour, then one new stream written late into k of those hours; a 24h window ending now.

Proxy flags: exact (-metadata-max-staleness=0).

| changed hours | main: refresh, request's own VL calls | change: refresh, request's own VL calls | Loki | VL select calls while it ran and settled, main / change | counts by hour (change) | same labels as Loki, main / change |
| --- | --- | --- | --- | --- | --- | --- |
| `1 of 22 hours` | 0.011 s; 14 calls | 0.005 s; 5 calls | 0.002 / 0.002 s | 14 / 5 | 1 | yes / yes |
| `6 of 22 hours` | 0.022 s; 47 calls | 0.006 s; 10 calls | 0.002 / 0.004 s | 47 / 10 | 1 | yes / yes |
| `16 of 22 hours` | 0.064 s; 71 calls | 0.013 s; 20 calls | 0.003 / 0.002 s | 71 / 20 | 1 | yes / yes |

Proxy flags: shipped defaults.

| changed hours | main: refresh, request's own VL calls | change: refresh, request's own VL calls | Loki | VL select calls while it ran and settled, main / change | counts by hour (change) | same labels as Loki, main / change |
| --- | --- | --- | --- | --- | --- | --- |
| `1 of 22 hours` | 0.011 s; 12 calls | 0.005 s; 4 calls | 0.003 / 0.003 s | 15 / 7 | 1 | yes / yes |
| `6 of 22 hours` | 0.023 s; 41 calls | 0.007 s; 10 calls | 0.003 / 0.003 s | 44 / 13 | 1 | yes / yes |
| `16 of 22 hours` | 0.064 s; 63 calls | 0.011 s; 20 calls | 0.002 / 0.002 s | 66 / 23 | 1 | yes / yes |

| changed hours | ask | request's own VL calls, main / change (both flag sets) |
| --- | --- | --- |
| `1 of 22 hours` | cold | 40 / 40 |
| `1 of 22 hours` | repeat | 0 / 0 |
| `1 of 22 hours` | repeat after refresh | 3 / 2-3 |
| `6 of 22 hours` | cold | 40 / 40 |
| `6 of 22 hours` | repeat | 0 / 0 |
| `6 of 22 hours` | repeat after refresh | 2-3 / 2-3 |
| `16 of 22 hours` | cold | 40 / 40 |
| `16 of 22 hours` | repeat | 0 / 0 |
| `16 of 22 hours` | repeat after refresh | 2-3 / 2-3 |

[//]: # (scenario:labels-late-rows:end)

## Label listings when VictoriaLogs counts slowly

A user opens the label browser in Grafana Explore, or an API client asks `/loki/api/v1/labels`,
`/loki/api/v1/label/{name}/values`, `/loki/api/v1/series` or `/loki/api/v1/index/stats`. On a large tenant the row count
the proxy takes to confirm a cached bucket of its label inventory reads every row of its window, which can take far longer
than listing the bucket. `/labels` used to wait for that count. It now cuts a count once it runs longer than the listing
it replaces by more than `-inventory-count-budget` (2s), then lists the bucket without it, and starts no count for that
tenant and query for `-inventory-count-slow-for` (5m).

- Ask: the first listing of a 3h window (cold), the same listing again (repeat), and the window moved by a minute
  (refresh), on main, the change and Loki; then a 24h `/labels` while each row count is 3 s slower than the listing
  (slow counts), every endpoint while every VictoriaLogs call is 3 s slower (slow VL), and every endpoint while the
  front proxy in front of VictoriaLogs has lost its backend (502 front). VictoriaLogs calls are the request's own, read
  from `X-Loki-VL-Backend-Calls`. Answers are compared with Loki's for the same request.

[//]: # (scenario:labels-count-budget:start)

Measured 2026-12-05. Main `c385e0f5`, change `40064bca`. Stack: local stack: VictoriaLogs v1.54.0 and Loki 3.7.10 in containers, main and change as host processes with default flags and -debug-vl-calls-header (VictoriaLogs calls read from X-Loki-VL-Backend-Calls), behind a front that delays or fails VictoriaLogs calls on demand; one sample per cell, on a host running other test suites. Data: 36 streams (app, env, pod, level) with a JSON line every 20 s over the last 3 hours, pushed alike to Loki and VictoriaLogs; slow counts: every row count 3 s slower, measured in a second run on the same stack and change with main `d6865247` and both builds with -label-style=underscores -metadata-field-mode=translated, a 24h window no build listed before; slow VL: every VictoriaLogs select call 3 s slower (the /labels row is left out, its window was cached by the previous step); 502 front: every call answered 502.

VictoriaLogs healthy.

| endpoint | ask | Loki | main | change | same answer as Loki, main / change |
| --- | --- | --- | --- | --- | --- |
| `labels` | cold | 0.001 s | 0.009 s; 20 calls | 0.009 s; 20 calls | yes / yes |
| `labels` | repeat | 0.001 s | 0.000 s; 0 calls | 0.000 s; 0 calls | yes / yes |
| `labels` | refresh | 0.001 s | 0.000 s; 0 calls | 0.000 s; 0 calls | yes / yes |
| `values` | cold | 0.001 s | 0.010 s; 39 calls | 0.009 s; 39 calls | yes / yes |
| `values` | repeat | 0.001 s | 0.000 s; 0 calls | 0.000 s; 0 calls | yes / yes |
| `values` | refresh | 0.001 s | 0.000 s; 0 calls | 0.000 s; 0 calls | yes / yes |
| `series` | cold | 0.003 s | 0.001 s; 1 calls | 0.001 s; 1 calls | yes / yes |
| `series` | repeat | 0.003 s | 0.000 s; 0 calls | 0.000 s; 0 calls | yes / yes |
| `series` | refresh | 0.003 s | 0.001 s; 1 calls | 0.001 s; 1 calls | yes / yes |
| `stats` | cold | 0.001 s | 0.002 s; 1 calls | 0.001 s; 1 calls | yes / yes |
| `stats` | repeat | 0.001 s | 0.000 s; 0 calls | 0.000 s; 0 calls | yes / yes |
| `stats` | refresh | 0.001 s | 0.001 s; 1 calls | 0.001 s; 1 calls | yes / yes |

VictoriaLogs: slow counts.

| endpoint | ask | main | change |
| --- | --- | --- | --- |
| `labels 24h` | cold | 3.03 s; 41 calls | 2.04 s; 41 calls |
| `labels 24h` | moved 10m | 3.01 s; 5 calls | 0.010 s; 19 calls |

VictoriaLogs: slow VL.

| endpoint | ask | main | change |
| --- | --- | --- | --- |
| `values` | cold | 9.02 s; 36 calls | 6.02 s; 34 calls |
| `series` | cold | 3.00 s; 1 calls | 3.00 s; 1 calls |
| `stats` | cold | 3.00 s; 1 calls | 3.00 s; 1 calls |

VictoriaLogs: 502 front.

| endpoint | ask | main | change |
| --- | --- | --- | --- |
| `labels` | cold | 500, 1.15 s | 500, 0.65 s |
| `values` | cold | 500, 0.003 s | 500, 0.001 s |
| `series` | cold | 500, 0.001 s | 500, 0.001 s |
| `stats` | cold | 500, 0.18 s | 500, 0.12 s |

[//]: # (scenario:labels-count-budget:end)

## Not shown here

Figures quoted in the pull requests of these changes that this page does not repeat.

The record no longer exists:

- #1887: the summed disk-cache lookup time of the window lookups (the per-lookup trace of the restart runs was
  overwritten by later runs).
- The pod-listing check: Loki's answer for single 1-hour windows, and the per-pod `/series` and log queries of sampled
  extra pods.

Not in the scope of this page:

- #1885: allocation, memory and p95 latency under a fixed request rate.
- #1880: the load run and the first-warm and idle costs.
- #1875: standing cost, cost by number of warmed names, the many-tenant and load runs, and the earlier first-listing
  tables of intermediate builds.
- #1887: benchmarks, and the window-cache hits of the stack run.
