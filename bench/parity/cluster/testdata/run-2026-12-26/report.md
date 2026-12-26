# Proxy vs Loki differential run

## Both sides healthy

```
{
 "after": {
  "checked": "2026-12-26T15:43:34Z",
  "lines_loki": 286952,
  "lines_vl": 286952,
  "log_after": {},
  "loki_ready": 200,
  "loki_restarts": 0,
  "ok": true,
  "proxy_ready": 200,
  "services_in_loki_metric": 28,
  "services_listed": 28,
  "slices": 6,
  "slices_differing": [],
  "vl_ready": 200,
  "vl_restarts": 0
 },
 "before": {
  "checked": "2026-12-26T14:29:28Z",
  "lines_loki": 286952,
  "lines_vl": 286952,
  "log_before": {},
  "loki_ready": 200,
  "loki_restarts": 0,
  "ok": true,
  "proxy_ready": 200,
  "services_in_loki_metric": 28,
  "services_listed": 28,
  "slices": 6,
  "slices_differing": [],
  "vl_ready": 200,
  "vl_restarts": 0
 },
 "corpus_entries": 9115,
 "loki": "http://127.0.0.1:34601",
 "loki_restarts_unchanged": true,
 "not_reproducible": 16,
 "proxy": "http://127.0.0.1:34702",
 "proxy_log_rose": {},
 "seconds": 4446,
 "skip_health": false,
 "stream_labels": [
  "Ab__C",
  "__x",
  "_x",
  "a_",
  "a__b",
  "a_b",
  "app",
  "case",
  "cluster",
  "component",
  "container",
  "db",
  "db_name",
  "detected_level",
  "env",
  "gpu",
  "instrumentation",
  "job",
  "level",
  "namespace",
  "pipeline",
  "pod",
  "role",
  "service_name",
  "version"
 ],
 "vl_restarts_unchanged": true,
 "window": [
  1798289160,
  1798292760
 ]
}
```

## Requests

| source | requests | same | differ | both empty | blocked |
|---|---:|---:|---:|---:|---:|
| grafana | 11 | 2 | 5 | 2 | 2 |
| loki-docs | 6 | 2 | 2 | 2 | 0 |
| repo | 94 | 2 | 88 | 2 | 2 |
| seeded | 18 | 2 | 12 | 2 | 2 |
| sweep | 240 | 6 | 228 | 4 | 2 |

## Gap signatures (211)

| # | id | impact | endpoint | head | kind | detail | queries | requests | example |
|---:|---|---|---|---|---|---|---:|---:|---|
| 1 | `8a9cc948` | explore-visible | query_range | label_replace | error-text | 400 with different text: parse error : syntax error: unexpected , | 1 | 2 | `label_replace({a="b"}, "d", "$1", "a", "(.*)")` — loki parse error at line 1, col 22: syntax error: unexpected , \| proxy parse error : syntax error: unexpected , |
| 2 | `41437fb1` | explore-visible | query_range | logs[label_format,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{namespace="prod"} \| label_format a="{{ .b \| substr 0 3 }}" \| label_format a="{{ .b \| trim }}" \|> ""` — loki - \| proxy Internal Server Error |
| 3 | `38abbb68` | explore-visible | query_range | logs[regexp,line-filter,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{service_name="nginx-ingress"} \|> "<_> x <_>" \| regexp "(?P<a>x)" !~ "a" or "b"` — loki - \| proxy Internal Server Error |
| 4 | `e6715d1c` | explore-visible | query_range | logs[line_format,line-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{namespace="prod"} \| line_format "{{ .a \| add 1 }}" \|~ "a" or "b" or "c" \|= ip("1.2.3.4")` — loki - \| proxy Internal Server Error |
| 5 | `5a6a6799` | explore-visible | query_range | logs[unpack,line_format,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{service_name="api-gateway"} \| line_format "{{ .a \| unixEpoch }}" \|> "<_>x" \| unpack` — loki - \| proxy Internal Server Error |
| 6 | `b116cb87` | explore-visible | query_range | sum[unwrap] | status | loki 200 proxy 500: rpc error: code = resourceexhausted desc = grpc: trying to send mes... | 1 | 2 | `sum (rate_counter({namespace="prod"} \| unwrap c [5m]))` — loki - \| proxy rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (67108865 vs. 67108864) |
| 7 | `e6b084e0` | explore-visible | query_range | logs[pattern,label_format,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{service_name="nginx-ingress"} \| label_format a="{{ .b \| trunc 3 }}" \| pattern '<ip> - <_>' \|> "<_>x"` — loki - \| proxy Internal Server Error |
| 8 | `7a5b98ab` | explore-visible | query_range | logs[regexp,line_format,line-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{service_name="nginx-ingress"} \| line_format "{{ .a \| b64dec }}" \|= ip("1.2.3.4") \| regexp '(?P<a>\d+)'` — loki - \| proxy Internal Server Error |
| 9 | `d70a89be` | explore-visible | query_range | logs[json,pattern] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{service_name="api-gateway"} \| pattern '<ip> - <_>' \| json a, b != "a" or "b"` — loki - \| proxy Internal Server Error |
| 10 | `40136feb` | explore-visible | query_range | logs[label_format,drop,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{namespace="prod"} \| drop a!="b" \| label_format a="{{ .b \| title }}" !> "<_>x"` — loki - \| proxy Internal Server Error |
| 11 | `d63894f7` | explore-visible | query_range | logs[label_format,line-filter,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{namespace="prod"} \| label_format a="{{ .b \| repeat 2 }}" \|> "x" \|= "a" or "b"` — loki - \| proxy Internal Server Error |
| 12 | `320fe25c` | explore-visible | query_range | logs[unpack,label_format,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{service_name="api-gateway"} \| unpack \| label_format a="{{ .b \| trim }}" !> "<_> <_>"` — loki - \| proxy Internal Server Error |
| 13 | `47ddd1a4` | explore-visible | query_range | logs[regexp,label_format,line-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{service_name="nginx-ingress"} \| regexp '(?P<a>\d+)' !~ "x" \| label_format a="{{ .b \| upper }}"` — loki - \| proxy Internal Server Error |
| 14 | `34b55115` | explore-visible | query_range | logs[logfmt,label_format,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{service_name="payment-service"} \| logfmt --strict --keep-empty a \| label_format a="{{ .b \| upper }}" !> "<_>x"` — loki - \| proxy Internal Server Error |
| 15 | `2414e31b` | explore-visible | query_range | quantile_over_time[unwrap,label-filter] | status | loki 200 proxy 500: rpc error: code = resourceexhausted desc = grpc: trying to send mes... | 1 | 2 | `quantile_over_time(.5, {namespace="prod"} \| unwrap duration_seconds(x) \| __error__=""[5m])` — loki - \| proxy rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (67108865 vs. 67108864) |
| 16 | `d5738ed0` | explore-visible | query_range | topk | error-text | 400 with different text: parse error at line N, col N: syntax error: unexpected + | 1 | 2 | `topk(+Inf, rate({a="b"}[5m]))` — loki parse error at line 1, col 7: syntax error: unexpected IDENTIFIER, expecting NUMBER \| proxy parse error at line 1, col 6: syntax error: unexpected + |
| 17 | `134226c8` | explore-visible | query_range | logs[line_format,drop,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{namespace="prod"} \| line_format "{{ .a \| duration_seconds }}" \|> "<_>x" \| drop a!="b"` — loki - \| proxy Internal Server Error |
| 18 | `58289f91` | explore-visible | query_range | logs[unwrap] | error-text | 400 with different text: parse error at line N, col N: syntax error: unexpected + | 1 | 2 | `+ sum_over_time({a="b"} \| unwrap c [5m])` — loki parse error at line 1, col 3: syntax error: unexpected SUM_OVER_TIME, expecting NUMBER \| proxy parse error at line 1, col 1: syntax error: unexpected + |
| 19 | `f1a6f5f8` | explore-visible | query_range | logs[logfmt,line_format,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{service_name="payment-service"} \| line_format "{{ .a \| b64enc }}" \|> "x" \| logfmt --strict --keep-empty a` — loki - \| proxy Internal Server Error |
| 20 | `1534bc34` | explore-visible | query_range | logs[logfmt] | error-text | 400 with different text: parse error at line N, col N: syntax error: unexpected ==, exp... | 1 | 2 | `{a=="b"} \| logfmt --strict` — loki parse error at line 0, col 3: syntax error: unexpected ==, expecting = or =~ or !~ or != \| proxy parse error at line 1, col 3: syntax error: unexpected... |
| 21 | `6def276a` | explore-visible | query_range | bytes_rate[pattern,label-filter] | status | loki 400 proxy 200: - | 1 | 2 | `bytes_rate({service_name="nginx-ingress"} \| pattern "<x>" \| x>5[1h])` — loki pipeline error: 'LabelFilterErr' for series: '{__error__="LabelFilterErr", __error_details__="strconv.ParseFloat: parsing \"10.1.34.211 - svc-account [2... |
| 22 | `bfe8f6cc` | explore-visible | query_range | logs[regexp,detected_level,label-filter,line-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{service_name="nginx-ingress"} \| regexp '(?P<a>\d+)' != "a" or "b" \| detected_level="error"` — loki - \| proxy Internal Server Error |
| 23 | `cd3b52ba` | explore-visible | query_range | logs[json] | error-text | 400 with different text: parse error at line N, col N: syntax error: unexpected + | 1 | 2 | `+ count_over_time({a="b"} \| json [1h])` — loki parse error at line 1, col 3: syntax error: unexpected COUNT_OVER_TIME, expecting NUMBER \| proxy parse error at line 1, col 1: syntax error: unexpected + |
| 24 | `bfba1ae7` | explore-visible | query_range | logs[pattern-filter] | error-text | 400 with different text: parse error : syntax error: unexpected $end | 1 | 2 | `{a="b"} \| foo \|> ""` — loki parse error at line 0, col 15: syntax error: unexpected \|> \| proxy parse error : syntax error: unexpected $end |
| 25 | `595c93e8` | explore-visible | query_range | max[unwrap] | status | loki 200 proxy 500: rpc error: code = resourceexhausted desc = grpc: trying to send mes... | 1 | 2 | `max(rate_counter({namespace="prod"} \| unwrap c [5m])) by ()` — loki - \| proxy rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (67108865 vs. 67108864) |
| 26 | `67bcbdad` | explore-visible | query_range | rate[pattern,label-filter] | status | loki 400 proxy 200: - | 1 | 2 | `rate({service_name="nginx-ingress"} \| pattern "<x>" \| x>5[5m])` — loki pipeline error: 'LabelFilterErr' for series: '{__error__="LabelFilterErr", __error_details__="strconv.ParseFloat: parsing \"10.2.97.42 - admin [26/Dec/2... |
| 27 | `565a0356` | explore-visible | query_range | logs[line_format,detected_level,label-filter,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `{namespace="prod"} \| line_format "{{ .a \| b64dec }}" \| detected_level="error" \|> "x"` — loki - \| proxy Internal Server Error |
| 28 | `8c0d3840` | explore-visible | query_range | avg[unwrap] | status | loki 200 proxy 500: rpc error: code = resourceexhausted desc = grpc: trying to send mes... | 1 | 2 | `avg without () (rate_counter({namespace="prod"} \| unwrap c [5m]))` — loki - \| proxy rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (67108865 vs. 67108864) |
| 29 | `65c38ba5` | explore-visible | query_range | sum_over_time | error-text | 400 with different text: parse error at line N, col N: syntax error: unexpected identifier | 1 | 2 | `sum_over_time by () (rate({a="b"}[5m]))` — loki parse error at line 1, col 15: syntax error: unexpected by, expecting ( \| proxy parse error at line 1, col 1: syntax error: unexpected IDENTIFIER |
| 30 | `45e1994b` | explore-visible | query_range | sort[drop,unwrap,label-filter] | status | loki 200 proxy 500: rpc error: code = resourceexhausted desc = grpc: trying to send mes... | 1 | 2 | `sort(quantile_over_time(0.9, {namespace="prod"} \| a != 1KB \| drop a!="b" \| unwrap duration_ms \| __error__="" [5m]))` — loki - \| proxy rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (67108865 vs. 67108864) |
| 31 | `687cfc78` | explore-visible | query_range | max[json,label-filter] | status | loki 400 proxy 200: - | 1 | 2 | `max by (level) (count_over_time({service_name="api-gateway"} \| json a, b \| a>1.5h \| a == 1KB [5m]))` — loki pipeline error: 'LabelFilterErr' for series: '{__error__="LabelFilterErr", __error_details__="time: invalid duration \"\"", a="", app="api-gateway", b="... |
| 32 | `202ed14c` | explore-visible | query_range | count[json,line_format,drop] | error-text | 400 with different text: pipeline error: Q for series: '{__error__=Q, __error_details__... | 1 | 2 | `count by (level) (count_over_time({service_name="api-gateway"} \| drop __error__ \| line_format "{{ .a \| mod 2 }}" \| json a [5m]))` — loki pipeline error: 'TemplateFormatErr' for series: '{__error__="TemplateFormatErr", __error_details__="template: line:1:8: executing \"line\" at <mod 2>: e... |
| 33 | `0d101aa6` | explore-visible | query_range | count[json,pattern,drop] | status | loki 200 proxy 500: rpc error: code = resourceexhausted desc = grpc: trying to send mes... | 1 | 2 | `count by (level) (count_over_time({service_name="api-gateway"} \| drop __error__, __error_details__ \| pattern "<a> <_> <b>" \| json a [5m]))` — loki - \| proxy rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (67108865 vs. 67108864) |
| 34 | `4e85d5a9` | explore-visible | query_range | max[json,pattern,unpack] | status | loki 200 proxy 500: rpc error: code = resourceexhausted desc = grpc: trying to send mes... | 1 | 2 | `max by (level) (count_over_time({service_name="api-gateway"} \| unpack \| json a \| pattern "<a> <_> <b>" [5m]))` — loki - \| proxy rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (67108865 vs. 67108864) |
| 35 | `d202e336` | explore-visible | query_range | count[json,pattern,unwrap] | status | loki 200 proxy 500: internal server error | 1 | 2 | `count by (level) (first_over_time({service_name="api-gateway"} \| pattern '<ip> - <_>' \| json a, b != "a" or "b" \| unwrap duration_ms [5m]))` — loki - \| proxy Internal Server Error |
| 36 | `045fc096` | explore-visible | query_range | count[line_format,unwrap,detected_level,label-filter,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `count by (level) (min_over_time({namespace="prod"} \| line_format "{{ .a \| b64dec }}" \| detected_level="error" \|> "x" \| unwrap duration_ms [5m]))` — loki - \| proxy Internal Server Error |
| 37 | `ae292732` | explore-visible | query_range | sum[line_format,drop,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `sum by (level) (count_over_time({namespace="prod"} \| line_format "{{ .a \| duration_seconds }}" \|> "<_>x" \| drop a!="b" [5m]))` — loki - \| proxy Internal Server Error |
| 38 | `68505e30` | explore-visible | query_range | max[logfmt,line_format,unwrap,label-filter,pattern-filter] | status | loki 200 proxy 500: internal server error | 1 | 2 | `max by (level) (quantile_over_time(0.9, {service_name="payment-service"} \| line_format "{{ .a \| b64enc }}" \|> "x" \| logfmt --strict --keep-empty a \| unw...` — loki - \| proxy Internal Server Error |
| 39 | `8451a546` | explore-visible | query_range | stddev[logfmt,unpack,drop] | status | loki 400 proxy 200: - | 1 | 2 | `stddev by (level) (count_over_time({service_name="payment-service"} \| logfmt \| unpack \| drop a="b" [5m]))` — loki pipeline error: 'JSONParserErr' for series: '{__error__="JSONParserErr", __error_details__="expecting json object(6), but it is not", amount="3247.45", ... |
| 40 | `b5342a53` | explore-visible | query_range | max[logfmt,unpack,line-filter] | status | loki 400 proxy 200: - | 1 | 2 | `max by (level) (count_over_time({service_name="payment-service"} \|~ "(?i)x" \| unpack \| logfmt a="b" [5m]))` — loki pipeline error: 'JSONParserErr' for series: '{__error__="JSONParserErr", __error_details__="expecting json object(6), but it is not", a="", app="payment... |

## Documented deviations (not gaps)

| id | rule | endpoint | detail | requests |
|---|---|---|---|---:|
| `cbd9c560` | drilldown/detected-labels-sampled-cardinality | detected_labels | label cardinality differs [drilldown/detected-labels-sampled-cardinality] | 1 |
