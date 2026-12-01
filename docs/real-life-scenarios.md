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
([configuration](configuration.md)). A first visit has no last answer and waits, as before. The landing page's
level charts are answered as the next scenario shows; its log samples are not covered and still wait.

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

Measured 2026-12-01 for [#1922](https://github.com/ReliablyObserve/loki-vl-proxy/pull/1922). Main `e9cc82e65`, change `4a8b8911e`. Stack: local host stack: VictoriaLogs v1.54.0 in process behind a shim delaying every call by 4 s (one shim per build); Grafana 13.3.1 with Logs Drilldown 3.2.0, one datasource per build; Playwright Chromium. Data: 800,000 generated rows over 26 hours, 40 services, their timestamps reaching about 20 minutes past the start of the runs, so rows become visible as time passes; Drilldown pages over the last 3h for service svc-01: a first visit and a second visit once the first finished, main before #1909 (e5e2efa67), main with #1909 (e9cc82e65) and the change one after another, each proxy started with empty caches; every request Grafana sent was sent again unchanged to main before #1909 (e5e2efa67) behind an undelayed VictoriaLogs, the reference, and its answer compared with the one Grafana got (query statistics left out); Loki not measured (the data is not in Loki).

| Logs Drilldown page in Grafana (first chart / complete) | main before #1909, first visit | main, first visit | change, first visit | main before #1909, second visit | main, second visit | change, second visit |
| --- | --- | --- | --- | --- | --- | --- |
| landing | 17.26 / 61.67 s | 17.20 / 61.65 s | 17.30 / 61.68 s | 9.15 / 45.21 s | 6.38 / 34.56 s | 3.15 / 24.21 s |
| service-logs | 5.20 / 13.18 s | 5.31 / 13.26 s | 5.27 / 13.21 s | 5.25 / 13.13 s | 5.25 / 9.20 s | 2.24 / 9.23 s |
| service-labels | 5.22 / 9.35 s | 5.29 / 9.41 s | 5.25 / 9.40 s | 5.25 / 9.39 s | 5.30 / 9.39 s | 2.25 / 9.23 s |
| service-fields | 5.24 / 9.24 s | 5.35 / 9.42 s | 5.19 / 9.25 s | 5.25 / 9.13 s | 5.36 / 9.22 s | 2.23 / 9.20 s |
| service-patterns | - / 9.12 s | - / 9.20 s | - / 9.15 s | - / 9.12 s | - / 9.22 s | - / 9.20 s |

| Landing page charts | charts | answered partial | newest point before the request's end (median / max) | newest point before the reference answer's (median / max) |
| --- | --- | --- | --- | --- |
| main before #1909, first visit | 20 | 0 | 6.70 / 26.70 s | 0.000 / 0.000 s |
| main, first visit | 20 | 0 | 7.20 / 7.20 s | 0.000 / 0.000 s |
| change, first visit | 20 | 0 | 14.00 / 14.00 s | 0.000 / 0.000 s |
| main before #1909, second visit | 20 | 0 | 5.10 / 25.10 s | 0.000 / 0.000 s |
| main, second visit | 20 | 0 | 6.50 / 26.50 s | 0.000 / 0.000 s |
| change, second visit | 20 | 20 | 132.70 / 132.70 s | 120.00 / 120.00 s |

Apart from the partial charts, answers differ from the reference's answer for that request in 19 places (requests of 436 checked):

- main, cold, landing: 1 of 43 (detected_labels)
- main, cold, service-logs: 1 of 6 (detected_fields)
- main, cold, service-labels: 1 of 11 (detected_fields)
- main, cold, service-fields: 1 of 8 (detected_fields)
- main, cold, service-patterns: 1 of 5 (detected_fields)
- change, cold, service-logs: 1 of 6 (detected_fields)
- change, cold, service-labels: 1 of 11 (detected_fields)
- change, cold, service-fields: 1 of 8 (detected_fields)
- change, cold, service-patterns: 1 of 5 (detected_fields)
- main, second visit, landing: 2 of 43 (detected_labels, index/volume)
- main, second visit, service-logs: 1 of 6 (detected_fields)
- main, second visit, service-labels: 2 of 10 (detected_fields, detected_labels)
- main, second visit, service-fields: 2 of 8 (detected_fields, detected_labels)
- main, second visit, service-patterns: 1 of 5 (detected_fields)
- change, second visit, landing: 1 of 43 (index/volume)
- change, second visit, service-logs: 1 of 6 (detected_fields)
- change, second visit, service-labels: 2 of 10 (detected_fields, detected_labels)
- change, second visit, service-fields: 2 of 8 (detected_fields, detected_labels)
- change, second visit, service-patterns: 2 of 5 (detected_fields, detected_labels)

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
