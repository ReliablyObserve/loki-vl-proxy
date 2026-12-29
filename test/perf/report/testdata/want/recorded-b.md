**unwrap-root-sum-series** — pr-smoke-b (2026-12-29, 4 runs, Loki profile aligned, warm p50; VictoriaLogs restarts 0→0)

| shape | range | base | pr | loki | change | result vs loki |
|---|---|---|---|---|---|---|
| RS1 original full-parser reproducer | 1h | 2.62s | 2.59s | 1.90s | same | same |

Results are compared only with the loki runs loki computed: 3 run(s) its results cache answered whole left out.

Verdict: 1 shape×range — 1 same; results: 0 new difference(s) from loki, 0 pre-existing (also on base).
