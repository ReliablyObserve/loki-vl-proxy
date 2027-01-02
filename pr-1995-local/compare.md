| page | range | backend requests | main = PR (identical) | PR vs Loki (identical) | settled |
|---|---|---|---|---|---|
| dd-fields | 15m | 18 | 18/18 | 15/18 identical, 4 explained | yes |
| dd-fields | 1h | 18 | 18/18 | 15/18 identical, 4 explained | yes |
| dd-landing | 15m | 43 | 43/43 | 40/43 identical, 3 explained | yes |
| dd-landing | 1h | 43 | 43/43 | 40/43 identical, 3 explained | yes |
| dd-service-logs | 15m | 7 | 7/7 | 4/7 identical, 3 explained | yes |
| dd-service-logs | 1h | 7 | 7/7 | 4/7 identical, 3 explained | yes |
| explore-logs-plain | 15m | 4 | 4/4 | 3/4 identical, 1 unexplained | yes |
| explore-logs-plain | 1h | 4 | 4/4 | 3/4 identical, 1 explained | yes |
| explore-metric-plain | 15m | 3 | 3/3 | 2/3 identical, 1 unexplained | yes |
| explore-metric-plain | 1h | 3 | 3/3 | 2/3 identical, 1 explained | yes |
| explore-numeric-equality-count | 15m | 3 | 3/3 | 2/3 identical, 1 explained | yes |
| explore-numeric-equality-error-logs | 15m | 4 | 4/4 | 2/4 identical, 1 explained, 1 unexplained | yes |
| explore-numeric-equality-logs | 15m | 4 | 4/4 | 3/4 identical, 1 explained | yes |
| explore-numeric-ordering-count | 15m | 3 | 3/3 | 2/3 identical, 1 explained | yes |
| explore-numeric-ordering-error-logs | 15m | 4 | 3/4 | 2/4 identical, 1 explained, 1 unexplained | yes |

### dd-fields 15m
- PR vs Loki (explained): query ('sum by (service_name_extracted) (count_over_time({service_name="otel-collector"} | servi: request only on one side (right) -- explained: Loki's _extracted suffix for a key named like a stream label, where the build does not return it (detected_fields: open, semantics/detected-fields-extracted-suffix; service/service.name: owner decision)
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/detected_fields?end=2026-12-02T14%3A45%3A00.000Z&query=%7: body: content differs (rows 14 vs 15) -- explained: Loki's _extracted suffix for a key named like a stream label, where the build does not return it (detected_fields: open, semantics/detected-fields-extracted-suffix; service/service.name: owner decision); the proxy also returns data, status; Loki lists fields in no fixed order
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/detected_labels?end=2026-12-02T14%3A45%3A00.000Z&query=%7: body: content differs (rows 9 vs 9) -- explained: sampled cardinality: Loki counts every stream its ingesters hold, not the requested window (registry drilldown/detected-labels-sampled-cardinality), the proxy the window's last 5 minutes (metadataMaxFieldNamesWindow); the label names match; the proxy also returns data, limit, status; Loki lists labels in no fixed order
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/drilldown-limits: body: content differs (rows 0 vs 0) -- explained: configuration probe: each backend publishes its own limits, version and settings (the proxy's pattern persistence)

### dd-fields 1h
- PR vs Loki (explained): query ('sum by (service_name_extracted) (count_over_time({service_name="otel-collector"} | servi: request only on one side (right) -- explained: Loki's _extracted suffix for a key named like a stream label, where the build does not return it (detected_fields: open, semantics/detected-fields-extracted-suffix; service/service.name: owner decision)
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/detected_fields?end=2026-12-02T14%3A45%3A00.000Z&query=%7: body: content differs (rows 14 vs 15) -- explained: Loki's _extracted suffix for a key named like a stream label, where the build does not return it (detected_fields: open, semantics/detected-fields-extracted-suffix; service/service.name: owner decision); the proxy also returns data, status; Loki lists fields in no fixed order
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/detected_labels?end=2026-12-02T14%3A45%3A00.000Z&query=%7: body: content differs (rows 9 vs 9) -- explained: sampled cardinality: Loki counts every stream its ingesters hold, not the requested window (registry drilldown/detected-labels-sampled-cardinality), the proxy the window's last 5 minutes (metadataMaxFieldNamesWindow); the label names match; the proxy also returns data, limit, status; Loki lists labels in no fixed order
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/drilldown-limits: body: content differs (rows 0 vs 0) -- explained: configuration probe: each backend publishes its own limits, version and settings (the proxy's pattern persistence)

### dd-landing 15m
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/detected_labels?end=2026-12-02T14%3A45%3A00.000Z&query=&s: body: content differs (rows 17 vs 17) -- explained: sampled cardinality: Loki counts every stream its ingesters hold, not the requested window (registry drilldown/detected-labels-sampled-cardinality), the proxy the window's last 5 minutes (metadataMaxFieldNamesWindow); the label names match; the proxy also returns data, limit, status; Loki lists labels in no fixed order
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/drilldown-limits: body: content differs (rows 0 vs 0) -- explained: configuration probe: each backend publishes its own limits, version and settings (the proxy's pattern persistence)
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/index/volume?end=2026-12-02T14%3A45%3A00.000Z&limit=5000&: body: content differs (rows 0 vs 0) -- explained: volume bytes: VictoriaLogs sums stored line lengths, Loki its chunks' ingested bytes with structured metadata (registry loki_api_v1_index_volume, vl_cannot); the series match

### dd-landing 1h
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/detected_labels?end=2026-12-02T14%3A45%3A00.000Z&query=&s: body: content differs (rows 17 vs 17) -- explained: sampled cardinality: Loki counts every stream its ingesters hold, not the requested window (registry drilldown/detected-labels-sampled-cardinality), the proxy the window's last 5 minutes (metadataMaxFieldNamesWindow); the label names match; the proxy also returns data, limit, status; Loki lists labels in no fixed order
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/drilldown-limits: body: content differs (rows 0 vs 0) -- explained: configuration probe: each backend publishes its own limits, version and settings (the proxy's pattern persistence)
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/index/volume?end=2026-12-02T14%3A45%3A00.000Z&limit=5000&: body: content differs (rows 0 vs 0) -- explained: volume bytes: VictoriaLogs sums stored line lengths, Loki its chunks' ingested bytes with structured metadata (registry loki_api_v1_index_volume, vl_cannot); the series match

### dd-service-logs 15m
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/detected_fields?end=2026-12-02T14%3A45%3A00.000Z&query=%7: body: content differs (rows 14 vs 15) -- explained: Loki's _extracted suffix for a key named like a stream label, where the build does not return it (detected_fields: open, semantics/detected-fields-extracted-suffix; service/service.name: owner decision); the proxy also returns data, status; Loki lists fields in no fixed order
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/detected_labels?end=2026-12-02T14%3A45%3A00.000Z&query=%7: body: content differs (rows 9 vs 9) -- explained: sampled cardinality: Loki counts every stream its ingesters hold, not the requested window (registry drilldown/detected-labels-sampled-cardinality), the proxy the window's last 5 minutes (metadataMaxFieldNamesWindow); the label names match; the proxy also returns data, limit, status; Loki lists labels in no fixed order
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/drilldown-limits: body: content differs (rows 0 vs 0) -- explained: configuration probe: each backend publishes its own limits, version and settings (the proxy's pattern persistence)

### dd-service-logs 1h
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/detected_fields?end=2026-12-02T14%3A45%3A00.000Z&query=%7: body: content differs (rows 14 vs 15) -- explained: Loki's _extracted suffix for a key named like a stream label, where the build does not return it (detected_fields: open, semantics/detected-fields-extracted-suffix; service/service.name: owner decision); the proxy also returns data, status; Loki lists fields in no fixed order
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/detected_labels?end=2026-12-02T14%3A45%3A00.000Z&query=%7: body: content differs (rows 9 vs 9) -- explained: sampled cardinality: Loki counts every stream its ingesters hold, not the requested window (registry drilldown/detected-labels-sampled-cardinality), the proxy the window's last 5 minutes (metadataMaxFieldNamesWindow); the label names match; the proxy also returns data, limit, status; Loki lists labels in no fixed order
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/drilldown-limits: body: content differs (rows 0 vs 0) -- explained: configuration probe: each backend publishes its own limits, version and settings (the proxy's pattern persistence)

### explore-logs-plain 15m
- PR vs Loki: resource /api/datasources/uid/*/resources/index/stats?query=%7Benv%3D%22production%22%7D&start=1796: body: content differs (rows 0 vs 0)
- PR vs Loki index/stats: streams 3363, chunks 3363, entries 69342, bytes 6934200 vs streams 3363, chunks 3363, entries 69341, bytes 14865408

### explore-logs-plain 1h
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/index/stats?query=%7Benv%3D%22production%22%7D&start=1796: body: content differs (rows 0 vs 0) -- explained: bytes and chunks are Loki's chunk accounting, which VictoriaLogs has no equivalent of; streams and entries match
- PR vs Loki index/stats: streams 13493, chunks 13493, entries 283803, bytes 28380300 vs streams 13493, chunks 13493, entries 283803, bytes 60739584

### explore-metric-plain 15m
- PR vs Loki: resource /api/datasources/uid/*/resources/index/stats?query=%7Benv%3D%22production%22%7D&start=1796: body: content differs (rows 0 vs 0)
- PR vs Loki index/stats: streams 3363, chunks 3363, entries 69342, bytes 6934200 vs streams 3363, chunks 3363, entries 69341, bytes 14865408

### explore-metric-plain 1h
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/index/stats?query=%7Benv%3D%22production%22%7D&start=1796: body: content differs (rows 0 vs 0) -- explained: bytes and chunks are Loki's chunk accounting, which VictoriaLogs has no equivalent of; streams and entries match
- PR vs Loki index/stats: streams 13493, chunks 13493, entries 283803, bytes 28380300 vs streams 13493, chunks 13493, entries 283803, bytes 60739584

### explore-numeric-equality-count 15m
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/index/stats?query=%7Benv%3D%22production%22%2Capp%3D%22ap: body: content differs (rows 0 vs 0) -- explained: bytes and chunks are Loki's chunk accounting, which VictoriaLogs has no equivalent of; streams and entries match
- PR vs Loki index/stats: streams 494, chunks 494, entries 12134, bytes 1213400 vs streams 494, chunks 494, entries 12134, bytes 4156416

### explore-numeric-equality-error-logs 15m
- PR vs Loki: query ('sum by (level, detected_level) (count_over_time({env="production",app="api-gateway",quer: series sets differ: 0 only left [], 3 only right ['(\'log-volume-A\', \'\', \'{"detected_level": "error", "level": "error"}\')', '(\'log-volume-A\', \'\', \'{"detected_level": "info", "level": "info"}\')']
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/index/stats?query=%7Benv%3D%22production%22%2Capp%3D%22ap: body: content differs (rows 0 vs 0) -- explained: bytes and chunks are Loki's chunk accounting, which VictoriaLogs has no equivalent of; streams and entries match
- PR vs Loki index/stats: streams 494, chunks 494, entries 12134, bytes 1213400 vs streams 494, chunks 494, entries 12134, bytes 4156416

### explore-numeric-equality-logs 15m
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/index/stats?query=%7Benv%3D%22production%22%2Capp%3D%22ap: body: content differs (rows 0 vs 0) -- explained: bytes and chunks are Loki's chunk accounting, which VictoriaLogs has no equivalent of; streams and entries match
- PR vs Loki index/stats: streams 494, chunks 494, entries 12134, bytes 1213400 vs streams 494, chunks 494, entries 12134, bytes 4156416

### explore-numeric-ordering-count 15m
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/index/stats?query=%7Benv%3D%22production%22%2Capp%3D%22ap: body: content differs (rows 0 vs 0) -- explained: bytes and chunks are Loki's chunk accounting, which VictoriaLogs has no equivalent of; streams and entries match
- PR vs Loki index/stats: streams 494, chunks 494, entries 12134, bytes 1213400 vs streams 494, chunks 494, entries 12134, bytes 4156416

### explore-numeric-ordering-error-logs 15m
- main vs PR: query ('{env="production",app="api-gateway",query_semantics_run_id=""} |= "\\"status\\"" | json : ('A', '', '{}'): content differs (rows 0 vs 1000)
- PR vs Loki: query ('sum by (level, detected_level) (count_over_time({env="production",app="api-gateway",quer: series sets differ: 0 only left [], 3 only right ['(\'log-volume-A\', \'\', \'{"detected_level": "error", "level": "error"}\')', '(\'log-volume-A\', \'\', \'{"detected_level": "info", "level": "info"}\')']
- PR vs Loki (explained): resource /api/datasources/uid/*/resources/index/stats?query=%7Benv%3D%22production%22%2Capp%3D%22ap: body: content differs (rows 0 vs 0) -- explained: bytes and chunks are Loki's chunk accounting, which VictoriaLogs has no equivalent of; streams and entries match
- PR vs Loki index/stats: streams 494, chunks 494, entries 12134, bytes 1213400 vs streams 494, chunks 494, entries 12134, bytes 4156416
