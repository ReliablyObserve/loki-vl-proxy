# Preserving writer order for historical logs

Use this procedure for a read-only proxy and a **single settled publication**
whose original file order is known to match the writer. Writers continue to
send logs directly to VictoriaLogs. Keep file positions in a separate
export so they do not become labels or change the log message.

A timestamp, a file name or an unordered VictoriaLogs result cannot tell you
which of two different messages was sent first. If the original files and
positions are gone, leave archive verification disabled. A newly generated
digest cannot restore that history.

## Capture positions

| Collector tested | Source options | Event fields consumed by the adapter |
| --- | --- | --- |
| [Vector 0.49.0](https://rust-doc.vector.dev/vector/sources/file/struct.FileConfig.html) | File source with `offset_key: position` | `file`, `position`, `message` |
| [Fluent Bit 4.0.12](https://docs.fluentbit.io/manual/data-pipeline/inputs/tail) | Tail with `Path_Key file` and `Offset_Key position` | `file`, `position`, `log` |
| [OpenTelemetry Collector Contrib 0.138.0](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/receiver/filelogreceiver/README.md) | Filelog with `include_file_path: true` and `include_file_record_offset: true` | OTLP JSON log body, `log.file.path`, `log.file.record_offset` |
| [vlagent](https://docs.victoriametrics.com/victorialogs/vlagent/) | Read checkpoints help resume collection | No verified per-record adapter. Do not assign a checkpoint to individual messages. |

Use the following options on a dedicated export branch before parsing,
redaction or multiline processing. Keep the existing ingestion branch and
strip the new tracking fields there. Use a separate export per physical file
generation. A reused path alone is ambiguous after rotation.

Vector file source:

```yaml
sources:
  source_logs:
    type: file
    include: ["/sealed/app.log"]
    read_from: beginning
    offset_key: position
```

Fluent Bit tail input:

```ini
[INPUT]
    Name tail
    Path /sealed/app.log
    Read_from_Head true
    Path_Key file
    Offset_Key position
```

OpenTelemetry filelog receiver:

```yaml
receivers:
  filelog:
    include: ["/sealed/app.log"]
    start_at: beginning
    include_file_path: true
    include_file_record_offset: true
```

Export one JSON object per line for Vector or Fluent Bit. For OpenTelemetry
use uncompressed OTLP JSON with one batch per line. Each event must retain
the complete original text of one UTF-8 JSON line without the trailing LF.
The adapter accepts byte offsets at line beginnings. Do not combine readers
or cross file generations in one event file.

In an isolated check, each of the three readers supplied 912 positions over
two controlled files. After shuffling the deliveries, all three rebuilt the
same archive for each file. Only Vector forwarded logs to VictoriaLogs.
The rotation and restart checks used replayed exports. These tests do not
establish completeness on a production installation.

## Build a sealed archive

The offline tool reads local files. Run it on a trusted host with Python
3.10 or later. Treat the manifest as trusted configuration because it names
local input files. Keep the originals and event exports immutable. Limit
access to them as you would for the original logs.

Each source line must carry a UTC timestamp with nine fractional digits,
a nonempty message, and string fields. For example:

```json
{"_time":"2026-12-01T10:00:00.000000001Z","_msg":"started","app":"api","key":"a"}
```

Create a manifest like the following. Replace the digest with the SHA-256
of the exact source file including its final newline, recorded by the sender
at seal time. Paths for source and events are relative to the manifest.
The path inside each collector event must equal `path`.

```json
{
  "publication": "demo-001",
  "tenant": "1",
  "stream_fields": ["app"],
  "stream_aliases": {"service_name": "app"},
  "metadata_defaults": {"detected_level": "unknown"},
  "generation_count": 1,
  "generations": [{
    "sequence": 0,
    "format": "vector",
    "path": "/sealed/app.log",
    "source": "app.0.log",
    "events": "app.0.events.jsonl",
    "sha256": "<source digest>"
  }]
}
```

Use `vector`, `fluent-bit` or `otel` for the format. Use the effective tenant
ID, or the empty string for a deployment with tenancy disabled. The alias
and default above are examples. Include them only if they match the actual
categorized response. All non-stream fields except `_time` and `_msg` become
structured metadata. The archive requires nonempty metadata.

For rotation, list successive immutable generations in known publication
order with consecutive sequence numbers starting at zero. Set generation_count
to the independently known total. Each new generation starts at offset zero.
Never choose order by file name or wall clock. Reject ambiguous rotations,
multiple writers without a common order and publication across independent
flushes. The tool cannot discover an omitted final file or a wrong ordering
if the manifest itself is incorrect.

```sh
python3 scripts/compat/order_archive.py publication.json order.jsonl
```

The command prints the SHA-256 of the completed archive. Save it with the
publication identifier and backend scope in an independent deployment
record. The command refuses to overwrite an existing output. After a
restart, rebuild to a fresh path from the same sealed inputs and compare
the digest. Duplicate deliveries of identical bytes at the same offset
are harmless. Gaps, mismatches and indistinguishable duplicate entries
at distinct offsets fail the build.

Each source is limited to 64 MiB and one million positions. Each group
is limited to 64 entries and less than 64 KiB. The adapter also applies
a conservative 64 MiB staging bound and the proxy enforces its own tenant
budget. Do not split one tied group across archives.

## Deploy and verify

Mount the same read-only archive on each replica and supply its expected
digest independently. Helm example:

```yaml
extraArgs:
  log-order-history: "true"
  log-order-archive: /etc/proxy/order.jsonl
  log-order-archive-sha256: "<archive digest from the deployment record>"
```

The matching CLI flags use the same names with a leading dash. Rotate all
replicas together. A mismatched digest prevents startup. A matching digest
cannot authenticate the writer or catch a simultaneous substitution of
the manifest and the archive.

Query a settled stream in both directions with the header
`X-Loki-Response-Encoding-Flags: categorize-labels`. Compare the selected
messages, timestamps and metadata to the source before rollout. Inspect
`loki_vl_proxy_log_order_groups_total` for `source_selected` and
`source_unproven`. Test a small page and a shifted window. See the
[configuration guide](configuration.md) for budgets and index reuse.
