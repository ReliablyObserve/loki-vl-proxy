### Daily perf smoke (2026-12-31, main `c2`)

9 shape x range rows, 10 comparable timings (cold and warm, both Loki profiles), 0 where Loki did not answer 200.

Cache reuse: 9 rows measured, VictoriaLogs calls 9 cold and 0 on the repeats; 9 rows repeat without calling VictoriaLogs.

The two repeats are measured apart. A repeat that moves the window by a minute reads the buckets it lacks: 0 VictoriaLogs calls, 0 bytes against 1.40726e+08 bytes cold, judged by bytes. The calls are each request's own count where the proxy reports it, without its background calls.

An exact repeat (the same request asked again at a settled window) is the cache's to answer: 9 rows measured, 0 without a VictoriaLogs call, 18 calls in all.

| Mode | Rows | Below Loki | Close | 1-2x | Above 2x |
|---|---|---|---|---|---|
| cold | 1 | 1 | 0 | 0 | 0 |
| warm | 9 | 6 | 2 | 0 | 1 |

First asks (the pattern state not built yet; held to an absolute bound, not to Loki's time): 8 rows, 3 above their bound.
- drilldown-patterns / DP1 patterns of a plain-text service / 1h / loki-defaults: 0.540s, bound 0.35s (Loki 0.012s from its ingester's state) **above the bound**
- drilldown-patterns / DP1 patterns of a plain-text service / 6h / loki-defaults: 0.012s, bound 0.3s (Loki 0.015s from its ingester's state)
- drilldown-patterns / DP1 patterns of a plain-text service / 24h / loki-defaults: 0.009s, bound 0.3s (Loki 0.013s from its ingester's state)
- drilldown-patterns / DP2 patterns of an environment / 1h / loki-defaults: 4.338s, bound 0.35s (Loki 0.140s from its ingester's state) **above the bound**
- drilldown-patterns / DP2 patterns of an environment / 6h / loki-defaults: 0.129s, bound 3.5s (Loki 0.153s from its ingester's state)
- drilldown-patterns / DP3 patterns on a broad level selector / 1h / loki-defaults: 2.598s, bound 0.35s (Loki 0.104s from its ingester's state) **above the bound**
- drilldown-patterns / DP3 patterns on a broad level selector / 6h / loki-defaults: 0.087s, bound 2.5s (Loki 0.128s from its ingester's state)
- drilldown-patterns / DP3 patterns on a broad level selector / 24h / loki-defaults: 0.075s, bound 0.95s (Loki 0.131s from its ingester's state)

#### Rows above 2x Loki: 1

- drilldown-patterns / DP1 patterns of a plain-text service / 6h / loki-defaults / warm: 0.275s against Loki 0.015s

#### Exact repeats that called VictoriaLogs: 9

- drilldown-patterns / DP1 patterns of a plain-text service / 1h / loki-defaults: 2 call(s), 0 bytes
- drilldown-patterns / DP1 patterns of a plain-text service / 24h / loki-defaults: 2 call(s), 0 bytes
- drilldown-patterns / DP1 patterns of a plain-text service / 6h / loki-defaults: 2 call(s), 0 bytes
- drilldown-patterns / DP2 patterns of an environment / 1h / loki-defaults: 2 call(s), 0 bytes
- drilldown-patterns / DP2 patterns of an environment / 24h / loki-defaults: 2 call(s), 0 bytes
- drilldown-patterns / DP2 patterns of an environment / 6h / loki-defaults: 2 call(s), 0 bytes
- drilldown-patterns / DP3 patterns on a broad level selector / 1h / loki-defaults: 2 call(s), 0 bytes
- drilldown-patterns / DP3 patterns on a broad level selector / 24h / loki-defaults: 2 call(s), 0 bytes
- drilldown-patterns / DP3 patterns on a broad level selector / 6h / loki-defaults: 2 call(s), 0 bytes

#### Rows whose cache reuse dropped since the previous day: 0


#### Weekly ratchet rows lost: 1

- drilldown-patterns / DP1 patterns of a plain-text service / 1h / loki-defaults: result differs from Loki
