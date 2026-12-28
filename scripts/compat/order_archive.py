"""Build a read-only proxy archive from one sealed sender publication."""
import argparse
import calendar
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile

MAX_BYTES = 64 << 20


def require(ok, message):
    if not ok:
        raise ValueError(message)


def unique_pairs(items):
    data = dict(items)
    require(len(data) == len(items), "duplicate JSON key")
    return data


def decode(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs)


def records(path):
    with path.open("rb") as f:
        while raw := f.readline(MAX_BYTES + 1):
            require(len(raw) <= MAX_BYTES, "oversized batch")
            yield decode(raw)


def collector_format(obj):
    formats = [kind for field, kind in (("resourceLogs", "otel"), ("message", "vector"),
                                         ("log", "fluent-bit")) if field in obj]
    require(len(formats) == 1, "unknown or ambiguous collector")
    return formats[0]


def offsets(kind, path):
    auto = kind == "auto"
    for obj in records(path):
        if auto:
            detected = collector_format(obj)
            require(kind in ("auto", detected), "mixed collector formats")
            kind = detected
        if kind == "otel":
            for resource in obj["resourceLogs"]:
                for scope in resource["scopeLogs"]:
                    for record in scope["logRecords"]:
                        attrs = unique_pairs([(a["key"], a["value"]) for a in record["attributes"]])
                        offset = attrs["log.file.record_offset"]["intValue"]
                        require(type(offset) is int or (type(offset) is str and
                                re.fullmatch("[0-9]{1,20}", offset)), "invalid OTLP offset")
                        yield (attrs["log.file.path"]["stringValue"],
                               int(offset),
                               record["body"]["stringValue"])
        else:
            yield obj["file"], obj["position"], obj["message" if kind == "vector" else "log"]


def recovered_lines(root, generation):
    """Verify a rotated LF file against the original writer digest before use."""
    require(generation.get("writer_order_confirmed") is True, "unconfirmed publication")
    auto = generation["format"] == "auto"
    if auto:
        require(isinstance(generation["path"], str) and generation["path"], "missing source path")
    rows = {}
    size = 0
    for name, pos, message in offsets(generation["format"], root / generation["events"]):
        if auto and name != generation["path"]:
            continue
        require(name == generation["path"], "unexpected source path")
        require(type(pos) is int and 0 <= pos < MAX_BYTES, "invalid offset")
        require(isinstance(message, str) and message and "\n" not in message, "invalid record")
        raw = message.encode() + b"\n"
        if pos in rows:
            require(rows[pos] == raw, "conflicting delivery")
            continue
        size += len(raw)
        require(size <= MAX_BYTES and len(rows) < 1000000, "generation too large")
        rows[pos] = raw

    digest = hashlib.sha256()
    cursor = 0
    positions = sorted(rows)
    for pos in positions:
        require(pos == cursor, "gap or overlap")
        digest.update(rows[pos])
        cursor += len(rows[pos])
    require(cursor and digest.hexdigest() == generation["sha256"], "wrong generation")
    for pos in positions:
        yield decode(rows.pop(pos))


def verified_lines(root, generation):
    """Match every event to its exact byte range, including duplicate deliveries."""
    sealed = generation["format"] == "sealed-writer"
    if generation["format"] == "auto":
        require("source" not in generation, "auto requires a collector-only export")
    else:
        require(sealed or generation["format"] in ("otel", "vector", "fluent-bit"), "unknown sender")
    if not sealed and "source" not in generation:
        yield from recovered_lines(root, generation)
        return
    source = root / generation["source"]
    with source.open("rb") as f:
        data = f.read(MAX_BYTES + 1)
    require(0 < len(data) <= MAX_BYTES and data.endswith(b"\n"), "not a sealed LF generation")
    require(hashlib.sha256(data).hexdigest() == generation["sha256"], "wrong generation")
    if sealed:
        # File order is evidence only for an independently attested publication.
        # Never choose this path because a collector export is missing.
        require("events" not in generation and generation.get("writer_order_confirmed") is True,
                "expected an attested writer file without collector events")
        count = generation.get("published_records")
        require(type(count) is int and 0 < count <= 1000000 and count == data.count(b"\n"),
                "publication count mismatch")
        cursor = 0
        while cursor < len(data):
            end = data.index(b"\n", cursor)
            yield decode(data[cursor:end])
            cursor = end + 1
        return
    seen = set()
    for name, pos, message in offsets(generation["format"], root / generation["events"]):
        require(name == generation["path"], "unexpected source path")
        require(type(pos) is int and 0 <= pos < len(data), "invalid offset")
        require(pos == 0 or data[pos-1] == 10, "offset inside record")
        require("\n" not in message and data.startswith(message.encode() + b"\n", pos),
                "event differs from source")
        seen.add(pos)
        require(len(seen) <= 1000000, "generation has too many records")
    cursor = 0
    while cursor < len(data):
        require(cursor in seen, "missing event")
        end = data.index(b"\n", cursor)
        yield decode(data[cursor:end])
        cursor = end + 1


def nanos(text):
    require(re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{9}Z", text),
            "expected UTC timestamp with nine fractional digits")
    dt = datetime.datetime.strptime(text[:19], "%Y-%m-%dT%H:%M:%S")
    return str(calendar.timegm(dt.timetuple()) * 10**9 + int(text[20:29]))


def build(manifest, output, expected=None):
    spec = decode(manifest.read_bytes())
    require(isinstance(spec["tenant"], str) and isinstance(spec["publication"], str)
            and spec["publication"], "missing scope")
    require(type(spec["generation_count"]) is int and
            spec["generation_count"] == len(spec["generations"]), "missing generation")
    fields = spec["stream_fields"]
    require(isinstance(fields, list) and fields and all(isinstance(k, str) and k for k in fields)
            and len(set(fields)) == len(fields), "bad stream fields")
    groups = {}
    total = 0
    for seq, gen in enumerate(spec["generations"]):
        require(type(gen["sequence"]) is int and gen["sequence"] == seq, "generation sequence gap")
        for record in verified_lines(manifest.parent, gen):
            stamp = nanos(record.pop("_time"))
            line = record.pop("_msg")
            stream = {k: record.pop(k) for k in fields}
            for dst, src in spec.get("stream_aliases", {}).items():
                require(dst not in stream and dst not in record, "stream alias collision")
                stream[dst] = stream[src]
            for k, v in spec.get("metadata_defaults", {}).items():
                record.setdefault(k, v)
            require(isinstance(line, str) and line and record, "missing message or metadata")
            require(not stream.keys() & record.keys(), "ambiguous field")
            require(all(isinstance(v, str) for v in [*stream.values(), *record.values()]), "non-string field")
            identity = (stamp, tuple(sorted(stream.items())))
            rows = groups.setdefault(identity, [])
            entry = {"line": line, "metadata": record}
            require(entry not in rows and len(rows) < 64, "ambiguous or oversized tie group")
            rows.append(entry)
            total += len(json.dumps([entry, stream]))
            require(total <= MAX_BYTES, "split publication into smaller exports")
    require(groups, "empty publication")

    def chunks():
        for (stamp, labels), entries in groups.items():
            group = dict(tenant=spec["tenant"], timestamp=stamp, stream=dict(labels), entries=entries)
            raw = canonical(group) + b"\n"
            require(len(raw) < 65536, "archive exceeds proxy bounds")
            yield raw

    if output is None:
        return check_chunks(chunks(), expected)
    return publish(output, chunks(), expected)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def check_chunks(chunks, expected, target=None):
    digest = hashlib.sha256()
    size = 0
    for raw in chunks:
        size += len(raw)
        require(size <= MAX_BYTES, "archive exceeds proxy bounds")
        if target is not None:
            target.write(raw)
        digest.update(raw)
    require(size and (expected is None or digest.hexdigest() == expected), "archive digest mismatch")
    return digest.hexdigest()


def publish(output, chunks, expected=None):
    with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as f:
        try:
            pin = check_chunks(chunks, expected, f)
            f.flush()
            os.fsync(f.fileno())
            os.link(f.name, output)
        finally:
            os.unlink(f.name)
    return pin


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("output", type=Path, nargs="?")
    parser.add_argument("--verify-only", action="store_true", help="validate in memory without writing an archive")
    parser.add_argument("--expected-sha256", help="require the independently pinned archive digest before publishing")
    args = parser.parse_args()
    if args.verify_only != (args.output is None):
        parser.error("provide either an output path or --verify-only")
    try:
        print(build(args.manifest, args.output, args.expected_sha256))
    except (ValueError, KeyError, TypeError, OSError, AttributeError) as exc:
        parser.exit(1, f"archive rejected ({type(exc).__name__})\n")
