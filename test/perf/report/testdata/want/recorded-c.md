**sub-second-step** — pr-smoke-c (2026-12-29, 4 runs, Loki profile loki-defaults, warm p50; VictoriaLogs restarts 0→0)

| shape | range | base | pr | loki | change | result vs loki |
|---|---|---|---|---|---|---|
| SS1 count_over_time 5s window on a 200ms step | 5m-200ms | 0.00s | 0.00s | 0.07s | same | same |
| SS2 json duration_ms avg by service, 5m window on a 200ms step | 5m-200ms | 0.01s | 0.01s | 0.09s | same | same |
| SS3 rate by service, 1s window on a 200ms step | 5m-200ms | 0.00s | 0.00s | 0.04s | same | same |

Results are compared only with the loki runs loki computed: 9 run(s) its results cache answered whole left out.

Verdict: 3 shape×range — 3 same; results: 0 new difference(s) from loki, 0 pre-existing (also on base).
