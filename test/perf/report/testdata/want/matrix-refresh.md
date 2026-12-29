**synthetic** — synthetic-refresh (2026-12-29, 3 runs, Loki profile loki-defaults, warm p50; VictoriaLogs restarts 0→1, INVALID)

| shape | range | base | pr | loki | change | result vs loki | refresh base | refresh pr | refresh loki |
|---|---|---|---|---|---|---|---|---|---|
| S1 faster | 1h | 0.82s† | 0.11s† | 0.42s† | 7.5× | same | 0.71s | 0.31s | 0.41s |
| S2 broken | 1h | 0.30s† | 0.30s (**500**) | 0.30s† | **broken** | differs | — | — | — |
| S3 base rejects | 1h | 0.01s (**400**) | 0.20s† | 0.25s† | fixed | same | — | — | — |
| S4 rejected like Loki | 1h | 0.20s† | 0.01s (**400**) | 0.02s (**400**) | fixed | same | — | — | — |
| S5 stale \| piped | 1h | 0.20s | 0.21s† | 0.30s | same | differs | — | — | — |
| S6 stitched | 1h | 1.00s† | 1.00s† | 30.00s (**0**) | same | differs | — | — | — |
| S7 corrects base | 1h | 0.10s† | 0.50s† | 0.40s† | fixed | same | — | — | — |
| S8 error series | 1h | 0.10s† | 0.10s† | 0.10s† | **broken** | differs | — | — | — |
| S9 base unwell | 1h | 0.10s† (**200/500**) | 0.10s† | 0.10s† | fixed | same | — | — | — |
| S10 ünïcode — 𝔘 ✓ | 24h | 0.10s† | 0.10s† | 0.10s† | **broken** | differs | — | 0.10s | — |
| S11 base fails always | 1h | 0.05s (**500**) | 0.20s† | 0.20s† | fixed | same | — | — | — |
| S12 slower | 1h | 1.00s† | 2.00s† | 1.00s† | **slower** | differs | 1.50s | 1.50s (**200/502**) | 1.50s |
| S13 loki rejects | 1h | 0.10s (**400**) | 0.10s (**400**) | 0.10s (**400**) | same | same | — | — | — |

2 of 13 loki cold runs were answered from its results cache (its own counters say so): not a computed cold time.

Results are compared only with the loki runs loki computed: 1 run(s) its results cache answered whole, 1 ranked run(s) with more points than k per step left out.

† identical answers for windows a minute apart: served from a cache or a stale view, so the timing is not a like-for-like reference (base: 9 of 13, pr: 10 of 13, loki: 9 of 13).

Verdict: 13 shape×range — 5 fixed, 1 faster, 3 same, 1 slower, 3 broken; results: 5 new difference(s) from loki, 1 pre-existing (also on base).
