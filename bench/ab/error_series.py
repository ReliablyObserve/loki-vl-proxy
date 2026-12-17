"""Whether a proxy's pipeline error names a series Loki could have named.

Loki answers a metric query whose samples carry `__error__` with HTTP 400 `pipeline error: '<type>' for series:
'<series>'. ...` and names one series of the first step that holds one. Which one is Loki's choice at random: its
engine, over the same data and request, names a different series from one run to the next (recorded with the
engine oracle, registry case quality/pipeline-error-series-chosen-at-random). So the series in the proxy's text and
in Loki's differ even when both answers are right, and an exact text comparison cannot pass.

The check here accepts the proxy's text only when the rest of the answer is Loki's and the series it names is one
Loki could have named, proven against the same Loki:

* the two texts are the pipeline error template with the same error type and the same text after the series, and
  the proxy's series carries `__error__` of that type;
* Loki's earliest erroring step t0 of the request is found by asking the query over growing windows from the
  request's start on the request's grid (a window answers Loki's 400 exactly when an erroring sample is in it):
  doubling, then halving;
* a log query the shape declares ("error_series": {"log_query": ..., "range_s": ..., "pin_error_labels": ...}),
  with every label of the proxy's series pinned by a label filter, answers in t0's range window (t0 - range_s, t0]
  a line whose labels are exactly the series' (a line with more labels is another series): the series has an
  erroring sample at t0. Error labels are pinned and compared only where the log query sees them (a parser error,
  not an unwrap conversion, which happens after the last stage a log query runs).

* the original metric with those label filters at the first failing step returns exactly the proxy's 400 bytes.

Any other outcome (another type or template, a series without the error, no 400 for the whole window, no line, a
request that fails) keeps the difference.
"""

import hashlib
import json
import re
import urllib.parse

PIPELINE_ERROR = re.compile(r"pipeline error: '([A-Za-z]+)' for series: '(\{.*?\})'\.\n(.*)\Z", re.DOTALL)
LABEL = re.compile(r'\s*([A-Za-z_][A-Za-z0-9_]*)="((?:[^"\\]|\\.)*)"\s*(?:,|$)')
ERROR_LABELS = ("__error__", "__error_details__")
# Lines the pinned log query reads in the step's window: its pins select the series' lines, and a few with more labels.
LOG_LIMIT = 1000


def parts(text):
    """(error type, series text, text after the series) of a Loki pipeline error, None for any other text."""
    m = PIPELINE_ERROR.match(text) if isinstance(text, str) else None
    if not m:
        return None
    return m.group(1), m.group(2), m.group(3)


def labels_of(series):
    """The labels of a series written as Loki's labels.Labels.String() (`{a="1", b="2"}`), None when it does not read
    whole."""
    if not (series.startswith("{") and series.endswith("}")):
        return None
    body, out, at = series[1:-1], {}, 0
    while at < len(body):
        m = LABEL.match(body, at)
        if not m:
            return None
        try:
            out[m.group(1)] = json.loads('"' + m.group(2) + '"')
        except ValueError:
            return None
        at = m.end()
    return out


def quote(value):
    """A LogQL string literal of value."""
    return json.dumps(value, ensure_ascii=False)


def pinned_query(log_query, labels, pin_error_labels):
    """The shape's log query with a label filter per label of the series. __error_details__ is never pinned: a Loki
    label filter on it selects no line (recorded on the stack's Loki 3.7.10); the answer's labels are compared whole
    instead (check)."""
    pins = "".join(f" | {name}={quote(value)}" for name, value in sorted(labels.items())
                   if name != "__error_details__" and (pin_error_labels or name not in ERROR_LABELS))
    return log_query + pins


def same_error(status, text, kind):
    p = parts(text) if status == 400 else None
    return p is not None and p[0] == kind


def first_erroring_step(ask, start, step, steps, kind):
    """The index k of the first step whose window [start, start + k*step] answers the pipeline error of kind, None when
    the whole window does not. ask(k) -> (status, text)."""
    if not same_error(*ask(steps), kind):
        return None
    hi, lo = 0, -1
    while hi < steps and not same_error(*ask(hi), kind):
        lo, hi = hi, min(steps, max(1, hi * 2))
    if lo < 0:
        return hi
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if same_error(*ask(mid), kind):
            hi = mid
        else:
            lo = mid
    return hi


def check(shape, loki_text, proxy_text, loki_url, query, start, step, steps, request):
    """(valid, receipt) for a proxy's pipeline error against Loki's, both 400.

    request(url) -> (status, body bytes). The metric request asks [start, start + k*step] with the shape's query; the
    log query asks the pinned query forward, one line."""
    receipt = {"kind": "error-series-candidate"}
    spec = shape.get("error_series")
    loki, proxy = parts(loki_text), parts(proxy_text)
    if not isinstance(spec, dict) or not loki or not proxy:
        return False, dict(receipt, problem="not a pipeline error the shape checks")
    if loki[0] != proxy[0] or loki[2] != proxy[2]:
        return False, dict(receipt, problem="another error type or template")
    labels = labels_of(proxy[1])
    if labels is None or labels.get("__error__") != proxy[0]:
        return False, dict(receipt, problem="the proxy's series does not carry the error")
    probes = []
    invalid = []

    def ask(k):
        params = {"query": query, "start": start, "end": start + k * step, "step": step, "limit": 1, "direction": "backward"}
        status, body = request(f"{loki_url}/loki/api/v1/query_range?" + urllib.parse.urlencode(params))
        text = body.decode(errors="replace") if isinstance(body, bytes) else str(body)
        if status != 200 and not same_error(status, text, proxy[0]):
            invalid.append(k)
        probes.append([k, status])
        return status, text

    k = first_erroring_step(ask, start, step, steps, proxy[0])
    receipt["probes"] = probes
    if invalid:
        return False, dict(receipt, problem="first erroring step unavailable")
    if k is None:
        return False, dict(receipt, problem="Loki's whole window answers no pipeline error of that type")
    t0 = start + k * step
    rng = int(spec["range_s"])
    log = pinned_query(spec["log_query"], labels, spec.get("pin_error_labels", False))
    params = {"query": log, "start": f"{t0 - rng}000000001", "end": f"{t0}000000001", "limit": LOG_LIMIT, "direction": "forward"}
    url = f"{loki_url}/loki/api/v1/query_range?" + urllib.parse.urlencode(params)
    status, body = request(url)
    want = labels if spec.get("pin_error_labels", False) else {k: v for k, v in labels.items() if k not in ERROR_LABELS}
    lines = 0
    if status == 200:
        try:
            result = json.loads(body).get("data", {}).get("result", [])
            lines = sum(len(s.get("values", [])) for s in result if s.get("stream") == want)
        except (ValueError, AttributeError):
            return False, dict(receipt, t0=t0, log_query=log, log_status=status, problem="unreadable log answer")
    receipt.update(t0=t0, log_query=log, log_status=status, lines=lines)
    if status != 200 or lines == 0:
        return False, dict(receipt, problem="no line of the proxy's series in Loki's first erroring step")
    # Keep the original metric and all of its stages. Pin the labels immediately
    # after the declared log pipeline, before any unwrap. Compare the entire
    # response, including the error details, quoting and final newline.
    if query.count(spec["log_query"]) != 1:
        return False, dict(receipt, problem="ambiguous metric pipeline")
    metric = query.replace(spec["log_query"], pinned_query(spec["log_query"], labels, False), 1)
    params = {"query": metric, "start": t0, "end": t0, "step": step}
    status, body = request(f"{loki_url}/loki/api/v1/query_range?" + urllib.parse.urlencode(params))
    exact = status == 400 and body == proxy_text.encode("utf-8")
    receipt.update(metric_status=status, same_series_bytes=exact,
                   metric_sha256=hashlib.sha256(body).hexdigest() if isinstance(body, bytes) else None)
    if not exact:
        return False, dict(receipt, problem="same-series metric did not return identical HTTP 400 bytes")
    return True, receipt
