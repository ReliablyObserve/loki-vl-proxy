---
sidebar_position: 1
sidebar_label: Getting Started
description: Install and run loki-vl-proxy in minutes — binary, Docker, or Helm. Connect Grafana to VictoriaLogs using the native Loki datasource.
---

# Getting Started

## What You Need

- VictoriaLogs reachable from the proxy (`http://<host>:9428`)
- Grafana using a Loki datasource
- Go `1.27.5+` if running from source, or Docker for containerized runs

If different messages share a timestamp in one stream, read the
[collector guide](log-order-archives.md) before discarding the original
source positions. You can start with ordinary reads and no pipeline changes.

:::tip Latest release
Replace `<release>` throughout this page with the current version tag (no `v` prefix), as listed on [GitHub Releases](https://github.com/ReliablyObserve/loki-vl-proxy/releases).
:::

## Quick Local Run

```bash
go build -o loki-vl-proxy ./cmd/proxy
./loki-vl-proxy -backend=http://127.0.0.1:9428
```

Proxy frontend defaults to `:3100`.

## Direct Binary — Maximum Loki Compatibility

Use this as your starting point when running the binary directly (no Docker, no Kubernetes). Copy the block, adjust the backend URL and listen address, and run.

```bash
./loki-vl-proxy \
  # ── Server ────────────────────────────────────────────────────────────────
  -listen=:3100 \                         # Grafana points its Loki datasource here
  -backend=http://127.0.0.1:9428 \        # VictoriaLogs HTTP API

  # ── Maximum Loki compatibility (these are the binary defaults) ────────────
  # Translate OTel dotted labels (service.name → service_name) in every response.
  # Grafana label filters, variable queries, and LogQL all use underscores.
  -label-style=underscores \

  # Show only underscore-style labels in the Explore fields panel.
  # No dotted duplicates — the field list looks identical to real Loki.
  # Use "hybrid" instead if you need OTel trace correlation via service.name.
  -metadata-field-mode=translated \

  # Enable 3-tuple [timestamp, line, metadata] responses required by
  # Grafana 10+ Loki datasource for per-line label context in log details.
  -emit-structured-metadata=true \

  # Enable GET /loki/api/v1/patterns — the Patterns tab in Logs Drilldown.
  -patterns-enabled=true \

  # ── Tenant routing ─────────────────────────────────────────────────────────
  # Tenancy is off by default: X-Scope-OrgID is ignored and everyone reads
  # VictoriaLogs 0:0, as Loki with auth_enabled: false. See
  # docs/tenancy-and-auth.md for the setups.
  #
  # Named tenants: uncomment one option below (either turns tenancy on).
  #
  # Option A — inline JSON (small, static maps):
  # -tenant-map='{"team-alpha":{"account_id":"1","project_id":"1"},"team-beta":{"account_id":"1","project_id":"2"}}' \
  #
  # Option B — file with hot-reload on SIGHUP (large or changing maps):
  # -tenant-map-file=/etc/loki-vl-proxy/tenant-map.yaml \
  # -tenant-map-reload-interval=30s \

  # ── Optional tuning ────────────────────────────────────────────────────────
  -log-level=info                         # debug | info | warn | error
```

**Environment-variable equivalent** — create an `.env` file and `source` it before running:

```bash
# /etc/loki-vl-proxy/loki-vl-proxy.env
VL_BACKEND_URL=http://127.0.0.1:9428
LISTEN_ADDR=:3100
# TENANT_MAP='{"team-alpha":{"account_id":"1","project_id":"1"}}'
```

```bash
source /etc/loki-vl-proxy/loki-vl-proxy.env
./loki-vl-proxy -label-style=underscores -metadata-field-mode=translated \
  -emit-structured-metadata=true -patterns-enabled=true
```

(`-label-style`, `-metadata-field-mode`, `-emit-structured-metadata` and `-patterns-enabled` are set as flags; the `LABEL_STYLE` and `METADATA_FIELD_MODE` environment variables do not override the current defaults.)

**systemd unit** (production Linux hosts):

```ini
# /etc/systemd/system/loki-vl-proxy.service
[Unit]
Description=loki-vl-proxy — Loki-compatible proxy for VictoriaLogs
After=network.target

[Service]
User=loki-vl-proxy
EnvironmentFile=/etc/loki-vl-proxy/loki-vl-proxy.env
ExecStart=/usr/local/bin/loki-vl-proxy \
  -label-style=underscores \
  -metadata-field-mode=translated \
  -emit-structured-metadata=true \
  -patterns-enabled=true
Restart=on-failure
RestartSec=5s
# Protect the host — proxy needs no special privileges
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now loki-vl-proxy
sudo journalctl -u loki-vl-proxy -f
```

**Grafana datasource** — global single-tenant:

```yaml
datasources:
  - name: Logs
    type: loki
    url: http://localhost:3100
    jsonData:
      httpHeaderName1: X-Scope-OrgID
    secureJsonData:
      httpHeaderValue1: "0"   # ignored while tenancy is off; everyone reads VL 0:0
```

For named tenants, set `httpHeaderValue1` to the org ID string that matches a key in your `-tenant-map`. See [Tenancy and authentication](tenancy-and-auth.md) for every setup.

See [Configuration Reference](configuration.md) for the full flag list and [Translation Modes](translation-modes.md) for when to switch from `translated` to `hybrid`.

## Run With Docker

```bash
docker run --rm -p 3100:3100 ghcr.io/reliablyobserve/loki-vl-proxy:<release> \
  -backend=http://host.docker.internal:9428
```

Docker image sources:

- Primary: `ghcr.io/reliablyobserve/loki-vl-proxy:<release>`
- Mirror (when enabled in release secrets): `docker.io/reliablyobserve/loki-vl-proxy:<release>`

## Install With Helm

```bash
helm install loki-vl-proxy oci://ghcr.io/reliablyobserve/charts/loki-vl-proxy \
  --version <release> \
  --set extraArgs.backend=http://victorialogs:9428
```

The chart defaults to image `ghcr.io/reliablyobserve/loki-vl-proxy`. If you need Docker Hub:

```bash
helm install loki-vl-proxy oci://ghcr.io/reliablyobserve/charts/loki-vl-proxy \
  --version <release> \
  --set image.repository=docker.io/reliablyobserve/loki-vl-proxy \
  --set extraArgs.backend=http://victorialogs:9428
```

### Helm Deployment Recipes

```bash
# 1) Basic deployment
helm upgrade --install loki-vl-proxy oci://ghcr.io/reliablyobserve/charts/loki-vl-proxy \
  --version <release> \
  --set extraArgs.backend=http://victorialogs:9428

# 2) StatefulSet + persistent disk cache
#    disk-cache-max-bytes is a byte count (an int64 flag, no Gi suffix); cap it at
#    most half of persistence.size (10737418240 = 10 GiB of the 20Gi volume).
helm upgrade --install loki-vl-proxy oci://ghcr.io/reliablyobserve/charts/loki-vl-proxy \
  --version <release> \
  --set workload.kind=StatefulSet \
  --set persistence.enabled=true \
  --set persistence.size=20Gi \
  --set extraArgs.backend=http://victorialogs:9428 \
  --set extraArgs.disk-cache-max-bytes=10737418240

# 3) Multi-replica fleet with peer cache
helm upgrade --install loki-vl-proxy oci://ghcr.io/reliablyobserve/charts/loki-vl-proxy \
  --version <release> \
  --set replicaCount=3 \
  --set peerCache.enabled=true \
  --set extraArgs.backend=http://victorialogs:9428

# 4) OTLP metrics push to in-cluster collector (scrape endpoint disabled)
#    Turning off instrumentation also requires removing the dedicated metrics
#    listener and its Service port, otherwise the chart refuses to render.
helm upgrade --install loki-vl-proxy oci://ghcr.io/reliablyobserve/charts/loki-vl-proxy \
  --version <release> \
  --set extraArgs.backend=http://victorialogs:9428 \
  --set-string extraArgs.otlp-endpoint=http://otel-collector.monitoring.svc.cluster.local:4318/v1/metrics \
  --set-string extraArgs.server\\.register-instrumentation=false \
  --set-string extraArgs.metrics-listen= \
  --set service.metrics.enabled=false

# 5) Indexed label-values browse cache (hotset + paging/search)
helm upgrade --install loki-vl-proxy oci://ghcr.io/reliablyobserve/charts/loki-vl-proxy \
  --version <release> \
  --set extraArgs.backend=http://victorialogs:9428 \
  --set extraArgs.label-values-indexed-cache=true \
  --set extraArgs.label-values-hot-limit=200 \
  --set extraArgs.label-values-index-max-entries=200000 \
  --set extraArgs.label-values-index-persist-path=/cache/label-values-index.json \
  --set extraArgs.label-values-index-persist-interval=30s \
  --set extraArgs.label-values-index-startup-stale-threshold=60s \
  --set extraArgs.label-values-index-startup-peer-warm-timeout=5s
```

### Image Selection

Default chart image:
- `ghcr.io/reliablyobserve/loki-vl-proxy:<release>`

Alternative published image:
- `docker.io/reliablyobserve/loki-vl-proxy:<release>`

Explicit image override:

```bash
helm upgrade --install loki-vl-proxy oci://ghcr.io/reliablyobserve/charts/loki-vl-proxy \
  --version <release> \
  --set image.repository=docker.io/reliablyobserve/loki-vl-proxy \
  --set image.tag=<release> \
  --set extraArgs.backend=http://victorialogs:9428
```

For additional production guidance, see [Operations](operations.md).

## Metrics Dashboard Out-Of-Box Setup

The `Loki-VL-Proxy Metrics` dashboard supports both scrape and OTLP push. Select datasource from the dashboard `Datasource` variable:

1. Scrape mode: choose the datasource fed by your `ServiceMonitor`/Prometheus scrape path.
2. OTLP push mode: choose the datasource fed by your OTLP metrics path.
3. If VictoriaMetrics receives both scrape and OTLP metrics, use the same `VictoriaMetrics` datasource for both modes.

Minimal checks:

```promql
loki_vl_proxy_uptime_seconds
```

If this returns data in the selected datasource, dashboard panels should render without extra query edits.

## Grafana Datasource

```yaml
datasources:
  - name: Loki (via VL proxy)
    type: loki
    access: proxy
    url: http://loki-vl-proxy:3100
```

## Verify The Setup

```bash
curl -sS http://127.0.0.1:3100/ready
curl -sS http://127.0.0.1:3100/loki/api/v1/labels
```

If `/ready` is not `ok`, check backend connectivity and proxy logs first.

## Next Docs

- [Configuration](configuration.md)
- [Tenancy and authentication](tenancy-and-auth.md)
- [Operations](operations.md)
- [Testing](testing.md)
- [Compatibility Matrix](compatibility-matrix.md)

## Check tied log entries

For `first_over_time` and `last_over_time` on tied JSON samples, follow the
[metric order check](log-order-archives.md#check-first-and-last-samples).
The JSON position setting below works for log reads and supported first
and last queries. A pinned archive is an alternative when positions are absent.
For mixed datasets, start with [automatic checks](log-order-archives.md#automatic-checks-for-historical-windows) and leave the date unset.

Use a settled test stream with a known writer order and several different
messages at the same nanosecond. First run the default configuration.
If the original JSON messages already carry a trusted integer position
called `seq`, restart with the following additional CLI arguments.

```sh
-log-order-history=true -log-order-json-field=seq
```

The same settings in Helm values are

```yaml
extraArgs:
  log-order-history: "true"
  log-order-json-field: seq
```

Use a narrow interval containing only that group. Set START_NS and END_NS
to Unix nanoseconds bracketing the timestamp. Adjust the selector and
supply the same tenant and credentials on each request.

```sh
for direction in forward backward; do
  curl -fsSG http://localhost:3100/loki/api/v1/query_range \
    -H 'X-Loki-Response-Encoding-Flags: categorize-labels' \
    --data-urlencode 'query={app="api"}' \
    --data-urlencode "start=$START_NS" --data-urlencode "end=$END_NS" \
    --data-urlencode "direction=$direction" --data-urlencode 'limit=1'
done
```

Check the first and last message against the source. Repeat with a larger
limit and compare ordered values with the reference Loki if available.
Check the [verification counters and budget](configuration.md#historical-order-evidence).
HTTP 200 alone does not establish that the group was verified. If you have
no trusted sequence, see [other order modes](log-order-archives.md#choose-an-order-mode).
