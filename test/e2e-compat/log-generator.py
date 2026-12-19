#!/usr/bin/env python3
"""
Continuous realistic log generator for e2e testing.

Dual-writes to Loki + VictoriaLogs every INTERVAL seconds.
Produces 10 diverse services with realistic patterns, varied labels,
and message formats that exercise Explore, Drilldown pattern detection,
and proxy parity regression tests.

Services (all prod/data/ml/batch/ingress-nginx namespaces, no staging to avoid test conflicts):
  api-gateway      JSON HTTP access logs  (prod, us-east-1 + us-west-2)
  payment-service  logfmt transactions    (prod, us-east-1)
  auth-service     JSON auth events       (prod, us-east-1)
  nginx-ingress    nginx combined format  (ingress-nginx, us-east-1)
  worker-service   logfmt job queue       (prod, us-east-1)
  db-postgres      postgres log format    (data, us-east-1)
  cache-redis      logfmt cache ops       (data, us-east-1)
  frontend-ssr     JSON page events       (prod, us-east-1 + us-west-2)
  batch-etl        JSON batch jobs        (batch, us-east-1)
  ml-serving       JSON inference         (ml, us-east-1)
  checkout-svc     OTel structured_metadata (prod, us-east-1) [3-tuple values]
  inventory-svc    OTel structured_metadata (prod, us-east-1) [3-tuple values]
  notification-svc OTel structured_metadata (prod, us-east-1) [3-tuple values]
  pricing-svc      OTel structured_metadata (prod, us-east-1) [3-tuple values]
  otel-collector   OTel collector pipeline  (monitoring, us-east-1) [3-tuple values]
"""

import json
import random
import string
import time
import urllib.request
import urllib.error
import os
import sys
from datetime import datetime, timezone

LOKI_URL   = os.getenv("LOKI_URL",   "http://loki:3100")
VL_URL     = os.getenv("VL_URL",     "http://victorialogs:9428")
INTERVAL   = int(os.getenv("LOG_INTERVAL", "10"))   # seconds between batches
BATCH_SIZE = int(os.getenv("LOG_BATCH",    "8"))     # lines per service per batch
# Backfill: before the live loop, write LOG_BACKFILL_SECONDS of history ending
# at LOG_BACKFILL_END (unix seconds, default now), one batch per
# LOG_BACKFILL_INTERVAL seconds of simulated time, to both backends.
# LOG_BACKFILL_ONLY=1 exits after the backfill: bench/ab seeds a fresh stack
# this way with the data profile the live generator produces.
BACKFILL_SECONDS  = int(os.getenv("LOG_BACKFILL_SECONDS", "0"))
BACKFILL_INTERVAL = int(os.getenv("LOG_BACKFILL_INTERVAL", str(INTERVAL)))
BACKFILL_ONLY     = os.getenv("LOG_BACKFILL_ONLY", "0") == "1"
BACKFILL_SEED     = os.getenv("LOG_BACKFILL_SEED", "")
BACKFILL_END      = int(os.getenv("LOG_BACKFILL_END", "0"))  # unix seconds; 0 = now
# LOG_NO_LEVEL_LABEL=1 leaves the level out of the stream labels: the level then
# lives only in the log line (JSON and logfmt services), or nowhere (plain
# text), as for a collector that does not promote it. bench/ab uses it to
# measure the detected_level routes on rows with no stored level.
NO_LEVEL_LABEL    = os.getenv("LOG_NO_LEVEL_LABEL", "0") == "1"
# LOG_DISTINCT_TIMESTAMPS (default 1): every line of a live push gets a
# timestamp of its own, at least 1 µs after the previous line, as the backfill
# does. Loki keeps lines with equal timestamps in the order it received them,
# VictoriaLogs has no order for them, so first_over_time/last_over_time, the
# patterns miner and a log answer cut at its limit would differ between the two
# on ties that no client produces on purpose. LOG_DISTINCT_TIMESTAMPS=0 gives
# all lines of one stream in a push the same timestamp, to produce ties on
# purpose. The backfill always steps its lines, whatever this is set to.
DISTINCT_TIMESTAMPS = os.getenv("LOG_DISTINCT_TIMESTAMPS", "1") != "0"

# Simulated clock for the backfill, in nanoseconds. None in live mode. While
# set, every line gets its own timestamp 1 µs after the previous one, so no two
# lines share a timestamp and limit-capped log queries cut at the same line on
# Loki and VictoriaLogs.
_virtual_ns = None
# Last live timestamp handed out, in nanoseconds, so live lines never tie.
_live_last_ns = 0

# ── Helpers ────────────────────────────────────────────────────────────────────

def ns() -> str:
    """Current time as nanosecond epoch string (Loki push format)."""
    global _virtual_ns
    if _virtual_ns is not None:
        _virtual_ns += 1_000
        return str(_virtual_ns)
    return str(_live_ns())

def _live_ns() -> int:
    """Wall clock in nanoseconds; with distinct timestamps never equal to or below the last one handed out."""
    global _live_last_ns
    now = time.time_ns()
    if DISTINCT_TIMESTAMPS:
        now = max(now, _live_last_ns + 1_000)
        _live_last_ns = now
    return now

def _per_line_ts() -> bool:
    """True when every line takes its own timestamp (backfill, or live with distinct timestamps)."""
    return _virtual_ns is not None or DISTINCT_TIMESTAMPS

def now_utc() -> datetime:
    """Wall clock, or the simulated clock during a backfill."""
    if _virtual_ns is not None:
        return datetime.fromtimestamp(_virtual_ns / 1e9, tz=timezone.utc)
    return datetime.now(timezone.utc)

def rand_id(length=8) -> str:
    return ''.join(random.choices(string.hexdigits[:16], k=length))

def rand_trace_id() -> str:
    return ''.join(random.choices(string.hexdigits[:16], k=32))

def rand_span_id() -> str:
    return ''.join(random.choices(string.hexdigits[:16], k=16))

def rand_user() -> str:
    return random.choice([
        "usr_42", "usr_99", "usr_01", "usr_77", "usr_123",
        "usr_456", "usr_789", "usr_333", "usr_555", "usr_888",
    ])

def rand_ip() -> str:
    return f"10.{random.randint(0,5)}.{random.randint(1,254)}.{random.randint(1,254)}"

def rand_pod(app: str, suffix: str = "") -> str:
    return f"{app}-{rand_id(7)[:5]}-{rand_id(5)[:4]}{suffix}"

def push(payload: dict) -> bool:
    """Push to Loki. Returns True on success."""
    body = json.dumps(payload).encode()
    req = urllib.request.Request(
        f"{LOKI_URL}/loki/api/v1/push",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5):
            return True
    except Exception as e:
        print(f"[WARN] Loki push failed: {e}", file=sys.stderr)
        return False

def push_vl(payload: dict) -> bool:
    """Keep body keys distinct from labels and metadata, as in Loki.

    Auto-parsing at ingest would expose JSON-only keys before a query's
    parser and inflate Drilldown field breakdowns. Send the original line,
    including any literal _msg key, through both live and backfill paths.
    """
    body = json.dumps(payload).encode()
    req = urllib.request.Request(
        f"{VL_URL}/insert/loki/api/v1/push?disable_message_parsing=1",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5):
            return True
    except Exception as e:
        print(f"[WARN] VL push failed: {e}", file=sys.stderr)
        return False

def dual_push(streams: list):
    """Push a list of stream dicts to both Loki and VictoriaLogs."""
    payload = {"streams": streams}
    push(payload)
    push_vl(payload)

def stream(labels: dict, lines: list[str]) -> dict:
    """Build a Loki stream object from labels + log lines (2-tuple values)."""
    if _per_line_ts():
        return {"stream": labels, "values": [[ns(), line] for line in lines]}
    ts = ns()
    return {
        "stream": labels,
        "values": [[ts, line] for line in lines],
    }

def stream_with_metadata(labels: dict, entries: list[tuple[str, dict]]) -> dict:
    """Build a Loki stream object with OTel structured metadata (3-tuple values).

    entries: list of (log_line, metadata_dict) tuples.
    The structured metadata dict is appended as the third element per Loki push spec.
    """
    if _per_line_ts():
        return {"stream": labels, "values": [[ns(), line, meta] for line, meta in entries]}
    ts = ns()
    return {
        "stream": labels,
        "values": [[ts, line, meta] for line, meta in entries],
    }

# ── Log line generators ────────────────────────────────────────────────────────

METHODS  = ["GET", "POST", "PUT", "PATCH", "DELETE"]
API_PATHS = [
    "/api/v1/users", "/api/v1/users/{id}", "/api/v1/orders",
    "/api/v1/orders/{id}", "/api/v1/products", "/api/v1/cart",
    "/api/v1/payments", "/api/v1/subscriptions", "/api/v1/webhooks",
    "/api/v2/search", "/api/v2/recommendations", "/health", "/ready", "/metrics",
]
STATUS_WEIGHTS = [200]*60 + [201]*15 + [204]*5 + [400]*6 + [401]*4 + \
                 [403]*3 + [404]*4 + [429]*2 + [500]*2 + [502]*1 + [503]*1

def gen_api_gateway(n: int) -> list[str]:
    lines = []
    for _ in range(n):
        method = random.choice(METHODS)
        path   = random.choice(API_PATHS).replace("{id}", str(random.randint(1, 99999)))
        status = random.choice(STATUS_WEIGHTS)
        dur    = random.randint(1, 5000) if status >= 500 else random.randint(1, 300)
        level  = "error" if status >= 500 else ("warn" if status >= 400 else "info")
        entry  = {
            "service": {"name": "api-gateway"},
            "method": method, "path": path, "status": status,
            "duration_ms": dur,
            # Tracing context — realistic API gateway populates these per request.
            "trace_id":   rand_trace_id(),
            "span_id":    rand_span_id(),
            "request_id": rand_id(16),
            # Client context.
            "ip":         rand_ip(),
            "user_id":    rand_user(),
            "level":      level,
            "region":     random.choice(["us-east-1", "us-west-2", "eu-west-1"]),
            "version":    random.choice(["v1", "v2"]),
        }
        if status >= 400:
            err = random.choice([
                "user not found", "rate limit exceeded", "invalid token",
                "connection refused", "gateway timeout", "service unavailable",
            ])
            entry["error"] = err
        lines.append(json.dumps(entry))
    return lines

def gen_payment_service(n: int) -> list[str]:
    lines = []
    for _ in range(n):
        evt = random.choices(
            ["processed", "failed", "refunded", "disputed", "retrying"],
            weights=[70, 10, 8, 2, 10],
        )[0]
        amount = round(random.uniform(0.99, 9999.99), 2)
        currency = random.choice(["USD", "EUR", "GBP", "JPY", "CAD"])
        provider = random.choice(["stripe", "paypal", "braintree", "adyen"])
        latency  = random.randint(50, 8000)
        if evt == "processed":
            lines.append(
                f'level=info msg="payment {evt}" tx_id=tx_{rand_id(8)} '
                f'amount={amount} currency={currency} provider={provider} '
                f'latency_ms={latency} user_id={rand_user()}'
            )
        elif evt == "failed":
            code = random.choice(["card_declined", "insufficient_funds",
                                   "expired_card", "fraud_detected", "provider_error"])
            lines.append(
                f'level=error msg="payment {evt}" tx_id=tx_{rand_id(8)} '
                f'amount={amount} currency={currency} provider={provider} '
                f'error_code={code} user_id={rand_user()}'
            )
        elif evt == "retrying":
            attempt = random.randint(1, 5)
            lines.append(
                f'level=warn msg="payment retry" tx_id=tx_{rand_id(8)} '
                f'attempt={attempt} max_retries=5 provider={provider} '
                f'reason=timeout latency_ms={latency}'
            )
        else:
            lines.append(
                f'level=info msg="payment {evt}" tx_id=tx_{rand_id(8)} '
                f'amount={amount} currency={currency} provider={provider} '
                f'user_id={rand_user()}'
            )
    return lines

def gen_auth_service(n: int) -> list[str]:
    lines = []
    events = ["login", "logout", "token_refresh", "password_reset",
              "mfa_challenge", "session_expired", "api_key_created"]
    for _ in range(n):
        evt    = random.choice(events)
        uid    = rand_user()
        ip     = rand_ip()
        method = random.choice(["password", "oauth", "sso", "api_key"])
        ok     = random.random() > 0.05
        entry  = {
            "service": {"name": "auth-service"},
            "event": evt, "user_id": uid, "ip": ip, "success": ok,
            "auth_method": method, "mfa": random.choice([True, False]),
            "session_id": rand_id(16), "trace_id": rand_id(12),
        }
        if not ok:
            entry["failure_reason"] = random.choice([
                "wrong_password", "account_locked", "mfa_timeout",
                "too_many_attempts", "invalid_token",
            ])
            entry["level"] = "warn"
        else:
            entry["level"] = "info"
        lines.append(json.dumps(entry))
    return lines

def gen_nginx_ingress(n: int) -> list[str]:
    """Nginx combined log format — classic regex extraction target."""
    lines = []
    uas = [
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'curl/8.4.0', 'python-requests/2.31.0', 'Go-http-client/1.1',
        'Datadog Agent/7.52.0', 'kube-probe/1.28', 'Prometheus/2.47',
        'sqlmap/1.7.8#stable (https://sqlmap.org)',
    ]
    for _ in range(n):
        ip     = rand_ip()
        user   = random.choice(["-", "admin", "svc-account"])
        method = random.choice(METHODS)
        path   = random.choice(API_PATHS).replace("{id}", str(random.randint(1, 9999)))
        status = random.choice(STATUS_WEIGHTS)
        size   = random.randint(0, 102400)
        lat    = random.randint(1, 5000) / 1000.0
        ua     = random.choice(uas)
        now    = now_utc().strftime("%d/%b/%Y:%H:%M:%S +0000")
        lines.append(
            f'{ip} - {user} [{now}] "{method} {path} HTTP/1.1" '
            f'{status} {size} "-" "{ua}" {lat:.3f}'
        )
    return lines

def gen_worker_service(n: int) -> list[str]:
    lines = []
    queues = ["email", "sms", "webhook", "export", "import",
              "notifications", "analytics", "cleanup"]
    for _ in range(n):
        queue  = random.choice(queues)
        job_id = f"job_{rand_id(8)}"
        worker = f"w-{random.randint(1, 8)}"
        dur    = random.randint(50, 30000)
        evt    = random.choices(
            ["started", "completed", "failed", "retry", "enqueued", "dequeued"],
            weights=[15, 60, 8, 7, 5, 5],
        )[0]
        if evt == "completed":
            lines.append(
                f'level=info msg="job {evt}" queue={queue} job_id={job_id} '
                f'duration_ms={dur} worker={worker} retries=0'
            )
        elif evt == "failed":
            err = random.choice([
                "provider_unavailable", "timeout", "rate_limited",
                "invalid_payload", "dependency_failed",
            ])
            lines.append(
                f'level=error msg="job {evt}" queue={queue} job_id={job_id} '
                f'worker={worker} error="{err}" attempt={random.randint(1,5)}'
            )
        elif evt == "retry":
            lines.append(
                f'level=warn msg="job {evt}" queue={queue} job_id={job_id} '
                f'attempt={random.randint(1, 4)} max_retries=5 '
                f'backoff_ms={random.choice([100, 500, 1000, 5000])}'
            )
        else:
            lines.append(
                f'level=info msg="job {evt}" queue={queue} job_id={job_id} '
                f'worker={worker}'
            )
    return lines

def gen_postgres(n: int) -> list[str]:
    lines = []
    tables = ["users", "orders", "products", "payments", "sessions",
              "audit_log", "events", "notifications"]
    for _ in range(n):
        pid  = random.randint(10000, 99999)
        db   = random.choice(["app_prod", "app_reporting", "app_analytics"])
        evt  = random.choices(
            ["slow_query", "connection", "checkpoint", "lock_wait",
             "autovacuum", "error"],
            weights=[30, 20, 15, 15, 10, 10],
        )[0]
        now  = now_utc().strftime("%Y-%m-%d %H:%M:%S UTC")
        if evt == "slow_query":
            table = random.choice(tables)
            dur   = round(random.uniform(100, 30000), 3)
            lines.append(
                f'{now} [{pid}] {db} LOG: duration: {dur} ms  '
                f'statement: SELECT * FROM {table} WHERE id = $1 LIMIT $2'
            )
        elif evt == "connection":
            action = random.choice(["connection received", "connection authorized",
                                     "disconnection"])
            lines.append(
                f'{now} [{pid}] {db} LOG: {action}: '
                f'host={rand_ip()} port={random.randint(40000, 65000)}'
            )
        elif evt == "checkpoint":
            lines.append(
                f'{now} [{pid}] LOG: checkpoint complete: '
                f'wrote {random.randint(10, 5000)} buffers '
                f'({round(random.uniform(0.1, 50.0), 1)}%); '
                f'distance={random.randint(1000, 500000)} blks'
            )
        elif evt == "lock_wait":
            lines.append(
                f'{now} [{pid}] {db} LOG: process {pid} still waiting for '
                f'ShareLock on transaction {random.randint(1000000, 9999999)} '
                f'after {round(random.uniform(1000, 30000), 3)} ms'
            )
        elif evt == "autovacuum":
            table = random.choice(tables)
            lines.append(
                f'{now} [{pid}] {db} LOG: automatic vacuum of table '
                f'"{db}.public.{table}": index scans: {random.randint(0, 3)}, '
                f'pages: {random.randint(0, 500)} removed'
            )
        else:
            lines.append(
                f'{now} [{pid}] {db} ERROR: '
                + random.choice([
                    "deadlock detected",
                    "could not serialize access due to concurrent update",
                    "canceling statement due to conflict with recovery",
                    "SSL connection has been closed unexpectedly",
                ])
            )
    return lines

def gen_redis(n: int) -> list[str]:
    lines = []
    key_prefixes = ["user:", "session:", "product:", "cart:", "rate_limit:",
                    "feature_flag:", "cache:query:", "lock:"]
    for _ in range(n):
        prefix  = random.choice(key_prefixes)
        key_id  = rand_id(6)
        key     = f"{prefix}{key_id}"
        ttl     = random.randint(0, 86400)
        size    = random.randint(0, 65536)
        hit     = random.random() > 0.25
        op      = random.choices(
            ["get", "set", "del", "expire", "hget", "hset", "lpush", "zadd"],
            weights=[40, 20, 5, 10, 10, 5, 5, 5],
        )[0]
        level = "debug" if hit else "info"
        if op in ["get", "hget"]:
            result = "hit" if hit else "miss"
            lines.append(
                f'level={level} msg="cache {result}" key={key} '
                f'ttl={ttl}s size_bytes={size if hit else 0} op={op}'
            )
        elif op == "del":
            lines.append(f'level=debug msg="cache evict" key={key} reason=explicit')
        elif op == "expire":
            lines.append(
                f'level=debug msg="cache expire" key={key} '
                f'ttl={ttl}s reason={"ttl_reset" if hit else "expired"}'
            )
        else:
            lines.append(
                f'level=debug msg="cache write" key={key} op={op} '
                f'ttl={ttl}s size_bytes={size}'
            )
    return lines

def gen_frontend_ssr(n: int) -> list[str]:
    lines = []
    pages = [
        "/", "/dashboard", "/orders", "/products", "/profile",
        "/checkout", "/cart", "/search", "/settings", "/admin",
        "/api-docs", "/onboarding",
    ]
    events = ["page_view", "page_error", "api_call", "hydration",
              "navigation", "form_submit"]
    for _ in range(n):
        evt     = random.choices(events, weights=[40, 5, 25, 10, 15, 5])[0]
        path    = random.choice(pages)
        uid     = rand_user()
        sess    = rand_id(16)
        load_ms = random.randint(50, 5000)
        entry   = {
            "service": {"name": "frontend-ssr"},
            "event": evt, "path": path, "user_id": uid,
            "session_id": sess, "load_ms": load_ms,
            "region": random.choice(["us-east-1", "us-west-2"]),
        }
        if evt == "page_error":
            entry["error"]  = random.choice([
                "ChunkLoadError", "TypeError: Cannot read property",
                "Network request failed", "Hydration mismatch",
            ])
            entry["level"]  = "error"
        elif evt == "api_call":
            entry["api"]     = random.choice(API_PATHS).replace("{id}", "1")
            entry["status"]  = random.choice([200, 200, 200, 400, 500])
            entry["api_ms"]  = random.randint(5, 500)
            entry["level"]   = "warn" if entry["status"] >= 400 else "info"
        else:
            entry["level"]   = "info"
        lines.append(json.dumps(entry))
    return lines

def gen_batch_etl(n: int) -> list[str]:
    lines = []
    jobs = ["sync-users", "export-orders", "aggregate-metrics",
            "cleanup-sessions", "reindex-search", "backup-db",
            "compute-recommendations", "send-digests"]
    for _ in range(n):
        job      = random.choice(jobs)
        batch_id = f"batch_{rand_id(6)}"
        total    = random.randint(100, 100000)
        done     = random.randint(0, total)
        failed   = random.randint(0, max(1, total // 100))
        phase    = random.choice(["extract", "transform", "load", "validate",
                                  "complete", "failed"])
        dur      = round(random.uniform(0.5, 300.0), 2)
        entry    = {
            "service": {"name": "batch-etl"},
            "job": job, "batch_id": batch_id, "phase": phase,
            "total": total, "processed": done, "failed": failed,
            "duration_s": dur, "throughput_rps": round(done / max(dur, 0.1), 1),
        }
        if phase == "failed":
            entry["error"] = random.choice([
                "upstream_timeout", "schema_mismatch", "disk_full",
                "connection_pool_exhausted",
            ])
            entry["level"] = "error"
        elif failed > 0:
            entry["level"] = "warn"
        else:
            entry["level"] = "info"
        lines.append(json.dumps(entry))
    return lines

def gen_ml_serving(n: int) -> list[str]:
    lines = []
    models = ["rec-v3", "fraud-v2", "search-rank-v5",
              "sentiment-v1", "forecast-v4", "anomaly-v2"]
    for _ in range(n):
        model     = random.choice(models)
        req_id    = rand_id(12)
        lat_ms    = random.randint(2, 800)
        conf      = round(random.uniform(0.5, 0.99), 4)
        batch     = random.randint(1, 64)
        ok        = random.random() > 0.02
        entry     = {
            "service": {"name": "ml-serving"},
            "model": model, "request_id": req_id,
            "latency_ms": lat_ms, "confidence": conf,
            "batch_size": batch, "success": ok,
            "gpu_util_pct": random.randint(20, 98),
            "queue_depth": random.randint(0, 50),
        }
        if not ok:
            entry["error"] = random.choice([
                "model_timeout", "oom_killed", "input_shape_mismatch",
                "gpu_unavailable",
            ])
            entry["level"] = "error"
        elif lat_ms > 500:
            entry["level"] = "warn"
        else:
            entry["level"] = "info"
        lines.append(json.dumps(entry))
    return lines

OTEL_SERVICES = ["checkout-svc", "inventory-svc", "notification-svc", "pricing-svc"]
OTEL_ENVS     = ["production", "staging"]
OTEL_CLUSTERS = ["k8s-prod-us-east-1", "k8s-prod-us-west-2"]

def gen_otel_service(n: int, svc: str) -> list[tuple[str, dict]]:
    """Generate OTel-instrumented log entries with structured metadata 3-tuples.

    Returns list of (log_line, metadata_dict) pairs.
    Structured metadata carries OTel semantic convention fields:
    trace_id, span_id, service.name, service.version,
    deployment.environment, k8s.pod.name, k8s.namespace.name, k8s.cluster.name.
    """
    ops = ["handle_request", "db_query", "cache_lookup", "rpc_call",
           "publish_event", "consume_event", "validate_input", "send_response"]
    results: list[tuple[str, dict]] = []
    pod_name = rand_pod(svc)
    cluster  = random.choice(OTEL_CLUSTERS)
    env      = "production"
    version  = f"1.{random.randint(0, 9)}.{random.randint(0, 9)}"
    namespace = "prod"

    for _ in range(n):
        op       = random.choice(ops)
        trace_id = rand_trace_id()
        span_id  = rand_span_id()
        lat_ms   = random.randint(1, 600)
        ok       = random.random() > 0.05

        entry = {
            "message": f"{op} {'completed' if ok else 'failed'}",
            "level":   "error" if not ok else ("warn" if lat_ms > 400 else "info"),
            "duration_ms": lat_ms,
            "operation": op,
        }
        if not ok:
            entry["error"] = random.choice([
                "timeout", "connection_refused", "invalid_response",
                "rate_limited", "circuit_open",
            ])

        metadata = {
            "trace_id":                trace_id,
            "span_id":                 span_id,
            "service.name":            svc,
            "service.version":         version,
            "deployment.environment":  env,
            "k8s.pod.name":            pod_name,
            "k8s.namespace.name":      namespace,
            "k8s.cluster.name":        cluster,
        }
        results.append((json.dumps(entry), metadata))
    return results


def gen_otel_collector(n: int) -> list[tuple[str, dict]]:
    """Simulate OTel collector pipeline logs with rich span context in metadata."""
    pipelines = ["traces/otlp", "metrics/prometheus", "logs/loki"]
    results: list[tuple[str, dict]] = []
    pod_name  = rand_pod("otel-collector")
    cluster   = random.choice(OTEL_CLUSTERS)

    for _ in range(n):
        pipeline = random.choice(pipelines)
        received = random.randint(100, 10000)
        dropped  = random.randint(0, max(1, received // 50))
        trace_id = rand_trace_id()
        span_id  = rand_span_id()
        lat_ms   = random.randint(1, 200)

        entry = {
            "message":   f"pipeline {pipeline} flushed",
            "level":     "warn" if dropped > 0 else "info",
            "pipeline":  pipeline,
            "received":  received,
            "dropped":   dropped,
            "export_ms": lat_ms,
        }

        metadata = {
            "trace_id":               trace_id,
            "span_id":                span_id,
            "service.name":           "otel-collector",
            "service.version":        "0.96.0",
            "deployment.environment": "production",
            "k8s.pod.name":           pod_name,
            "k8s.namespace.name":     "monitoring",
            "k8s.cluster.name":       cluster,
        }
        results.append((json.dumps(entry), metadata))
    return results


# ── Service definitions ────────────────────────────────────────────────────────

def make_labels(app: str, namespace: str, cluster: str, level: str,
                pod_sfx: str = "", extra: dict | None = None) -> dict:
    """Build a full label set matching what Grafana Logs Drilldown expects."""
    labels = {
        # Both service_name AND app for full compatibility with all queries
        "service_name": app,
        "app":          app,
        "namespace":    namespace,
        "cluster":      cluster,
        "env":          "production" if namespace not in ("staging", "dev") else namespace,
        "level":        level,
        "pod":          rand_pod(app, pod_sfx),
        "container":    app.split("-")[0],
    }
    if NO_LEVEL_LABEL:
        del labels["level"]
    if extra:
        labels.update(extra)
    return labels

def _split_json_by_level(lines: list[str]) -> dict[str, list[str]]:
    """Group JSON log lines into per-level buckets matching their content level.

    Ensures the stream-label level always matches the entry's JSON level field,
    preventing VL from returning mismatched entries when level filters are applied.
    Lines without a parseable level default to 'info'.
    """
    buckets: dict[str, list[str]] = {}
    for line in lines:
        try:
            lvl = json.loads(line).get("level", "info") or "info"
        except Exception:
            lvl = "info"
        buckets.setdefault(lvl, []).append(line)
    return buckets


def _split_logfmt_by_level(lines: list[str]) -> dict[str, list[str]]:
    """Group logfmt log lines into per-level buckets matching their content level.

    Ensures the stream-label level always matches the logfmt level= field,
    preventing Loki/VL semantic divergence when level filters follow a parser stage.
    Lines without a parseable level default to 'info'.
    """
    buckets: dict[str, list[str]] = {}
    for line in lines:
        lvl = "info"
        for part in line.split():
            if part.startswith("level="):
                lvl = part[6:].strip('"\'') or "info"
                break
        buckets.setdefault(lvl, []).append(line)
    return buckets


def services_batch(n: int) -> list[dict]:
    """Generate one batch of streams for all services."""
    streams = []

    # ── api-gateway us-east-1 ─────────────────────────────────────────────
    # Generate a larger pool so each level bucket has sufficient entries,
    # then split by actual JSON level to keep stream label ≡ content level.
    for level, lines in _split_json_by_level(gen_api_gateway(n * 2)).items():
        streams.append(stream(make_labels(
            "api-gateway", "prod", "us-east-1", level,
            extra={"version": "v2"},
        ), lines))

    # ── api-gateway us-west-2 (second region — tests multi-cluster queries) ─
    for level, lines in _split_json_by_level(gen_api_gateway(max(1, n // 3))).items():
        streams.append(stream(make_labels(
            "api-gateway", "prod", "us-west-2", level,
            extra={"version": "v2"},
        ), lines))

    # ── payment-service ───────────────────────────────────────────────────
    for level, lines in _split_logfmt_by_level(gen_payment_service(n)).items():
        streams.append(stream(make_labels(
            "payment-service", "prod", "us-east-1", level,
        ), lines))

    # ── auth-service ──────────────────────────────────────────────────────
    for level, lines in _split_json_by_level(gen_auth_service(n)).items():
        streams.append(stream(make_labels(
            "auth-service", "prod", "us-east-1", level,
        ), lines))

    # ── nginx-ingress ─────────────────────────────────────────────────────
    streams.append(stream(make_labels(
        "nginx-ingress", "ingress-nginx", "us-east-1", "info",
        extra={"component": "controller"},
    ), gen_nginx_ingress(n)))

    # ── worker-service ────────────────────────────────────────────────────
    streams.append(stream(make_labels(
        "worker-service", "prod", "us-east-1", "info",
    ), gen_worker_service(n)))

    # ── db-postgres ───────────────────────────────────────────────────────
    streams.append(stream(make_labels(
        "db-postgres", "data", "us-east-1", "info",
        extra={"role": "primary", "db_name": "app_prod"},
    ), gen_postgres(max(1, n // 2))))

    # ── cache-redis ───────────────────────────────────────────────────────
    streams.append(stream(make_labels(
        "cache-redis", "data", "us-east-1", "debug",
        extra={"role": "master", "db": "0"},
    ), gen_redis(n)))

    # ── frontend-ssr us-east-1 ────────────────────────────────────────────
    for level, lines in _split_json_by_level(gen_frontend_ssr(n)).items():
        streams.append(stream(make_labels(
            "frontend-ssr", "prod", "us-east-1", level,
        ), lines))

    # ── frontend-ssr us-west-2 ────────────────────────────────────────────
    for level, lines in _split_json_by_level(gen_frontend_ssr(max(1, n // 2))).items():
        streams.append(stream(make_labels(
            "frontend-ssr", "prod", "us-west-2", level,
        ), lines))

    # ── batch-etl ─────────────────────────────────────────────────────────
    for level, lines in _split_json_by_level(gen_batch_etl(max(1, n // 2))).items():
        streams.append(stream(make_labels(
            "batch-etl", "batch", "us-east-1", level,
        ), lines))

    # ── ml-serving ────────────────────────────────────────────────────────
    for level, lines in _split_json_by_level(gen_ml_serving(n)).items():
        streams.append(stream(make_labels(
            "ml-serving", "ml", "us-east-1", level,
            extra={"gpu": "nvidia-a100"},
        ), lines))

    # ── OTel-instrumented services (structured metadata 3-tuples) ─────────
    # Each entry is [ts, log_line, metadata_dict] — exercises the proxy's
    # OTel structured_metadata detection and pass-through for both Loki and VL.
    for svc in OTEL_SERVICES:
        entries = gen_otel_service(max(1, n // 2), svc)
        # Group by level from the log line itself
        level_buckets: dict[str, list[tuple[str, dict]]] = {}
        for log_line, meta in entries:
            try:
                lvl = json.loads(log_line).get("level", "info") or "info"
            except Exception:
                lvl = "info"
            level_buckets.setdefault(lvl, []).append((log_line, meta))
        for level, lvl_entries in level_buckets.items():
            streams.append(stream_with_metadata(make_labels(
                svc, "prod", "us-east-1", level,
                extra={"instrumentation": "otel"},
            ), lvl_entries))

    # ── OTel collector (structured metadata 3-tuples, monitoring namespace) ─
    otel_col_entries = gen_otel_collector(max(1, n // 2))
    col_buckets: dict[str, list[tuple[str, dict]]] = {}
    for log_line, meta in otel_col_entries:
        try:
            lvl = json.loads(log_line).get("level", "info") or "info"
        except Exception:
            lvl = "info"
        col_buckets.setdefault(lvl, []).append((log_line, meta))
    for level, lvl_entries in col_buckets.items():
        streams.append(stream_with_metadata(make_labels(
            "otel-collector", "monitoring", "us-east-1", level,
            extra={"component": "collector"},
        ), lvl_entries))

    return streams


# ── Main loop ─────────────────────────────────────────────────────────────────

def wait_for_backends(max_wait: int = 120):
    """Wait for Loki and VL to be reachable before starting."""
    print("[INFO] Waiting for Loki and VictoriaLogs…", flush=True)
    deadline = time.time() + max_wait
    while time.time() < deadline:
        loki_ok = vl_ok = False
        try:
            urllib.request.urlopen(f"{LOKI_URL}/ready", timeout=3)
            loki_ok = True
        except Exception:
            pass
        try:
            urllib.request.urlopen(f"{VL_URL}/health", timeout=3)
            vl_ok = True
        except Exception:
            pass
        if loki_ok and vl_ok:
            print(f"[INFO] Backends ready (Loki={loki_ok}, VL={vl_ok})", flush=True)
            return
        time.sleep(3)
    print("[WARN] Timed out waiting for backends — starting anyway", flush=True)


# The exit status of a backfill whose push Loki answered with its push deadline (a 5xx whose body names
# DeadlineExceeded): Loki may or may not have stored that push, so the stack is not seeded again in place, but the
# harness may seed a fresh one (bench/ab/stack.py seed_fresh). Any other failure exits 1.
EXIT_LOKI_PUSH_DEADLINE = 75


class LokiPushDeadline(Exception):
    """Loki answered a backfill push with its push deadline."""


def post_strict(url: str, payload: dict):
    """POST a push payload and raise on any failure: a backfill must land on both backends."""
    req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=60):
            pass
    except urllib.error.HTTPError as e:
        body = e.read(4096).decode("utf-8", "replace")
        if url.startswith(LOKI_URL) and e.code >= 500 and "DeadlineExceeded" in body:
            raise LokiPushDeadline(f"HTTP {e.code} from {url}: {body.strip()}") from e
        raise


def alike_keys_batch(ts_ns: int) -> list:
    """The parser jobs for the unwrap-alike-keys A/B set, separate from the production selector."""
    rows = ({"zone.code": "east"}, {"zone_code": "east"},
            {"zone.code": "east", "zone_code": "west"}, {"zone_code": "west", "zone.code": "east"})
    streams = []
    for job in ("ka", "kf"):
        values = []
        for i, labels in enumerate(rows):
            fields = dict(labels, duration_ms=(ts_ns // 1_000_000_000 + i * i) % 97)
            line = json.dumps(fields) if job == "ka" else " ".join(f"{k}={v}" for k, v in fields.items())
            values.append([str(ts_ns + i * 1_000_000), line])
        streams.append({"stream": {"job": job, "service_name": "api"}, "values": values})
    # The flattened label alone cannot distinguish the third line from a west row.
    nested = ({"zone.code": "east", "duration_ms": 11},
              {"zone.code": "west", "duration_ms": 17},
              {"zone": {"code": "east"}, "zone.code": "west", "duration_ms": 3},
              {"zone.code": "west", "duration_ms": 23})
    streams.append({"stream": {"job": "kn", "service_name": "api"},
                    "values": [[str(ts_ns + i * 1_000_000), json.dumps(row)] for i, row in enumerate(nested)]})
    return streams


def stream_names_batch(ts_ns: int) -> list:
    """One stream whose label names carry runs and edges of underscores (a__b, a_, __x, _x, Ab__C beside a_b), for the
    stream-label-names A/B set. Loki keeps a stream label under the name it was pushed with. The stream has no env
    label, so the production selector of the control sets does not read it."""
    labels = {"service_name": "slname", "job": "slname", "a__b": "v-a__b", "a_": "v-a_", "__x": "v-__x",
              "_x": "v-_x", "a_b": "v-a_b", "Ab__C": "v-Ab__C"}
    return [{"stream": labels,
             "values": [[str(ts_ns + i * 1_000_000), f"stream names line {ts_ns // 1_000_000_000} {i}"] for i in range(3)]}]


def backfill(seconds: int, interval: int):
    """Write `seconds` of history ending now, oldest first, to both backends.

    Batches are generated on a simulated clock and pushed in chunks of
    simulated time. A failed push stops the backfill with a non-zero exit:
    one backend would then hold lines the other does not, so the only
    recovery is a fresh stack.
    LOG_BACKFILL_FLUSH_STREAMS optionally triggers /flush after a stream-object
    budget at successful dual-write boundaries; zero/unset disables it.
    """
    global _virtual_ns
    # Optional seed pacing, not a memory bound: /flush only triggers chunk work.
    flush_streams = int(os.getenv("LOG_BACKFILL_FLUSH_STREAMS", "0"))
    if flush_streams < 0:
        raise ValueError("LOG_BACKFILL_FLUSH_STREAMS must be nonnegative")
    alike_keys = os.getenv("LOG_BACKFILL_ALIKE_KEYS") == "1"
    stream_names = os.getenv("LOG_BACKFILL_STREAM_NAMES") == "1"
    since_flush, checkpoints = 0, 0
    if BACKFILL_SEED:
        random.seed(BACKFILL_SEED)
    end = BACKFILL_END or int(time.time())
    t, lines, pending, started = end - seconds, 0, [], time.time()
    while t < end:
        # Half a second past the batch second: every line sits well inside a
        # millisecond, a second and a step, so engines that round timestamps
        # to milliseconds (Loki) and ones that keep nanoseconds (VictoriaLogs)
        # put it in the same bucket.
        _virtual_ns = t * 1_000_000_000 + 500_000_000
        # Vary the batch size (seeded, so reproducible): with a constant line
        # rate every window of the same length would hold the same count, and
        # a correct answer could not be told from a cached one.
        pending.extend(services_batch(random.randint(max(1, BATCH_SIZE * 2 // 3), BATCH_SIZE * 4 // 3)))
        if alike_keys:
            pending.extend(alike_keys_batch(_virtual_ns))
        if stream_names:
            pending.extend(stream_names_batch(_virtual_ns))
        t += interval
        if len(pending) >= 400 or t >= end:
            payload = {"streams": pending}
            post_strict(f"{LOKI_URL}/loki/api/v1/push", payload)
            post_strict(f"{VL_URL}/insert/loki/api/v1/push?disable_message_parsing=1", payload)
            lines += sum(len(s["values"]) for s in pending)
            since_flush += len(pending)
            if flush_streams and since_flush >= flush_streams:
                with urllib.request.urlopen(urllib.request.Request(f"{LOKI_URL}/flush", method="POST"), timeout=60):
                    pass
                checkpoints += 1
                print(f"[INFO] backfill checkpoint={checkpoints} streams={since_flush} "
                      f"end={min(t, end)} flush triggered", flush=True)
                since_flush = 0
            pending = []
    _virtual_ns = None
    print(f"[INFO] backfill wrote {lines} lines over {seconds}s ending {end} "
          f"in {time.time() - started:.1f}s", flush=True)


def main():
    print(f"[INFO] Log generator starting: interval={INTERVAL}s batch={BATCH_SIZE}", flush=True)
    wait_for_backends()
    if BACKFILL_SECONDS > 0:
        try:
            backfill(BACKFILL_SECONDS, BACKFILL_INTERVAL)
        except LokiPushDeadline as e:
            print(f"[ERROR] Loki timed out a backfill push: {e}", file=sys.stderr, flush=True)
            sys.exit(EXIT_LOKI_PUSH_DEADLINE)
        if BACKFILL_ONLY:
            return

    cycle = 0
    while True:
        start = time.time()
        cycle += 1
        try:
            streams = services_batch(BATCH_SIZE)
            dual_push(streams)
            lines_total = sum(len(s["values"]) for s in streams)
            elapsed = time.time() - start
            print(
                f"[{datetime.now(timezone.utc).isoformat(timespec='seconds')}] "
                f"cycle={cycle} streams={len(streams)} lines={lines_total} "
                f"elapsed={elapsed:.2f}s",
                flush=True,
            )
        except Exception as e:
            print(f"[ERROR] cycle={cycle} failed: {e}", file=sys.stderr, flush=True)

        sleep_time = max(0, INTERVAL - (time.time() - start))
        time.sleep(sleep_time)


if __name__ == "__main__":
    main()
