# Preserving writer order for historical logs

Use this procedure for a read-only proxy and a **single settled publication**
whose original file order is known to match the writer. Writers continue to
send logs directly to VictoriaLogs. Keep file positions in a separate
export so they do not become labels or change the log message.

A timestamp, a file name or an unordered VictoriaLogs result cannot tell you
which of two different messages was sent first. If the original files and
positions are gone, leave archive verification disabled. A newly generated
digest cannot restore that history.

## Choose an order mode

The default configuration reads VictoriaLogs directly. No collector
adapter is required for the metadata index, normal queries or caching.
These options apply to log entries tied within a stream. They cannot
reconstruct a separate Loki instance's flush history, chunk boundaries
or index visibility. Use the same settings on every replica.

| Goal | CLI options | What to preserve on the write path |
| --- | --- | --- |
| Ordinary reads | None | Existing timestamps, messages and stream labels. No writer-order guarantee for ambiguous ties. |
| Observe without changing results | `-log-order-index-field=event_seq` with the disk index enabled | A distinct unsigned decimal field outside the stream labels. |
| Order by visible labels | `-log-order-metadata=true` | Distinct full labels. Equal labels cannot identify the writer order. |
| Verify a complete historical page | `-log-order-history=true` | Settled data. This enables metadata ordering but supplies no writer positions. |
| Select page members by position | History plus `-log-order-source-field=event_seq` | A trusted, visible structured metadata field. Display order still follows labels. |
| Verify using original JSON | History plus `-log-order-json-field=seq` | An existing top-level unique unsigned integer or canonical decimal string. Adding it changes the message. |
| Verify without changing messages | History plus `-log-order-archive` and `-log-order-archive-sha256` | An independently sealed ordered export. See the collector settings below. |
| Limit the verification read | `-log-order-history-max-pages` | No write change. Defaults to 16 page equivalents, or 65 with JSON or archive evidence. Set 0 or 1 to disable the extra read. |

Use JSON and archive evidence together only when their order agrees.
Neither can be combined with the structured metadata source option.
Use buffered reads (`-stream-response=false`), keep
`-emit-structured-metadata=true` and request categorized labels.
The [first query check](getting-started.md#check-tied-log-entries)
shows how to test both directions. Keep position fields out of stream
labels to avoid creating a stream per record. A byte offset is meaningful
only within its generation. Never merge independent offsets as one sequence.

Verification may increase cold latency and transfer. Compare backend calls,
bytes and latency for first, repeated and shifted reads. Reusing verified
positions cannot replace checking the current rows. See the
[limits and fallback rules](configuration.md#historical-order-evidence).

## Check whether existing history is recoverable

For each output series, compare all eligible numeric values at the winning
timestamp. If they agree, changing the order cannot change that sample.
Distinct values need a trusted ordering signal, even if two test runs agree.
Check the writer contract before selecting a field. In particular, a counter
that resets between writers can produce distinct numbers in the wrong order.
A field named `seq` alone proves nothing.

Compare the same windows with ordinary reads, with the trusted JSON field,
and with a pinned archive when available. Keep alignment, lowering, tenant,
grouping and cache state fixed. Compare HTTP status, series order, values
and backend calls separately. Position verification can add reads. Check
ties at both ends of a window and across file rotations before rollout.

## Check first and last samples

Match the proxy's `-align-queries-with-step` to Loki's
`-querier.align-querier-with-step` before comparing range results. With
alignment enabled, both ends round down. Without frontend alignment,
the metric splitter rounds the start down and the end up for the direct
JSON picks below with explicit bounds and a lookback at least one step.
For example, at a 60-second step, an end of 12:02:01 produces a last
evaluation at 12:02:00 when aligned and 12:03:00 otherwise.
This grid applies even when the archive cannot verify a group.

Concurrent picks of the same field can share a bounded VictoriaLogs read
within a replica. Each caller still applies its own grouping and series
limit. A failed verification is not cached. Sequential requests can
therefore each pay for verification and fallback. To check the actual
savings, compare VictoriaLogs request counters over the entire burst.

Enable historical reads with a pinned archive or an existing trusted JSON
position. For example, set `-log-order-history=true -log-order-json-field=seq`
and add `"seq":"1"`, `"seq":"2"`, `"seq":"3"` respectively to the example
messages **before ingestion**. Positions must be unique unsigned integers
in accepted writer order within each stream and nanosecond. The proxy
cannot validate the sender’s ordering contract. Do not assign positions
from a VictoriaLogs read. If both sources are configured, the archive
checks still apply. Group by a label to keep the extracted position out
of the result identity. Without grouping, `seq` can create more series.

With JSON positions alone, the proxy reads up to the configured page
budget including a spare row to detect truncation. It accepts a single
complete tied group. It rechecks current rows before using positions
from memory, disk or peers. Multiple times, duplicate positions, missing
positions and full pages fall back to normal evaluation, which may cost
another read and cannot guarantee writer order. Leave the JSON position
setting unset for datasets that lack this field. Configuring a missing
field adds verification work without recovering historical positions.

Use one stream selected by
`{app="api"}`, one timestamp in the window and three JSON messages in this
writer order. Keep all other labels and metadata identical.

```json
{"ms":9,"bucket":"a"}
{"ms":2,"bucket":"b"}
{"ms":5,"bucket":"a"}
```

Evaluate the following instant query one minute after that timestamp.
Append each grouping clause in the table, then repeat with
`last_over_time` in place of `first_over_time`.

```logql
first_over_time({app="api"} | json | unwrap ms [5m])
```

| Grouping clause | First | Last |
| --- | --- | --- |
| `by (app)` | api = 9 | api = 5 |
| `by (bucket)` | a = 9, b = 2 | a = 5, b = 2 |
| `by (missing)` | `{}` = 9 | `{}` = 5 |

Without a grouping clause, compare every remaining label including
`bucket`. The unwrapped field does not identify a series. Only the
matcher-label grouping with an archive can reuse the compact first/last pair. Other
eligible projections verify the rows before selecting a sample per series.
If the archive cannot establish the complete group, the normal evaluator
handles the request without a writer-order guarantee.

### Several timestamps in one instant query

With history enabled, a JSON position field and no archive, one complete
page for a single stream can contain several ties. Positions may restart
at each timestamp. Concurrent first and last queries over the same read
can share verification. Each query selects its own winner per output series.

At least one tie must have verified positions. Other batches can repeat
series already decided at a better timestamp. For a grouped instant query
a batch without positions may also decide a series when all its values at
the winning timestamp agree. The check is per output label, so two groups
may have different values. It establishes a sample, never a writer order.
Mixed missing and present grouping labels on this path fall back to the
ordinary evaluator. The proxy still checks all labels and numeric conversions. Distinct timestamps within the same
millisecond, excessive identity components, incomplete pages and unproven winners
use the ordinary evaluator. It cannot guarantee writer order in a tie.
Overlapping first and last requests for the same scoped selector, field
and window can share the in-flight count and data read when their row
limits agree. A completed count is never cached as permission for
another read. A single long request still counts before fetching data.

When every group is verified, an ungrouped instant query compares label
sets directly in the request. Wide labels do not require a second read
just because their combined text exceeds the index key limit. Each
name and value together must still fit the component budget. The proxy
stores no combined key for these vectors. Range queries still require
one timestamp for this optimization.

## Recover from the original writer file

If collector offsets were never exported, use `sealed-writer` only when
the sender independently confirms that the immutable file is the complete
accepted publication in writer order. Obtain the expected SHA-256 and
accepted record count from that publication record. A count and checksum
computed from an unknown file cannot establish its origin or order.

In the [manifest below](#build-a-sealed-archive), replace one generation
with the following object. The same source format, rotation rules and
limits apply. Omit `events` entirely. Missing collector events never
trigger this mode automatically.

```json
{
  "sequence": 0,
  "format": "sealed-writer",
  "source": "app.0.log",
  "sha256": "<source digest from the publication record>",
  "published_records": 456,
  "writer_order_confirmed": true
}
```

This bypasses the independent collector delivery check. Use collector
events when available. Never use a VictoriaLogs export, file modification
time or an inferred sort order as proof of publication. Lost positions
remain unknown when the original ordered source is unavailable.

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

For Vector, start with the [dedicated order reader](../examples/vector/order.yaml).
It reads sealed, immutable files named by generation and writes a local NDJSON
export. It sends nothing to VL. Mount the writer files read-only at `/sealed`
and a private persistent directory at `/var/lib/vector`. Use a separate state
directory per reader. Never point it at another Vector instance's checkpoints.
The export contains raw logs. Limit access and retire old exports after
verification. Use a fresh export and checkpoint directory for each bounded
batch when files can be deleted and inode numbers reused. Keep every input
file until verification completes. Never truncate or overwrite a watched file.

Vector file source for a filesystem with stable device and inode identities:

```yaml
sources:
  source_logs:
    type: file
    include: ["/sealed/app.log"]
    read_from: beginning
    fingerprint:
      strategy: device_and_inode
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

### Recover after file rotation

When the original file is gone, the same command can rebuild it in memory
from an intact Vector, Fluent Bit or OpenTelemetry export. In the generation
above, omit `source`, keep `events`, `path`, `format`, `sequence` and
`sha256`, and add `"writer_order_confirmed": true`. Only do this when file
order is independently confirmed as publication order. Use the SHA-256
recorded for the original LF-terminated file before rotation. A digest
calculated from the recovered events cannot establish that the tail is complete.

For a collector-only export with multiple files, set `"format": "auto"`.
The adapter detects Vector, Fluent Bit or OTLP JSON and selects the exact
`path` from the manifest. Use one collector format per export. Keep different
generations of a reused path separate. Ambiguous formats, missing paths and
incomplete files fail verification. Explicit formats still require a single
path. This mode does not infer a trusted path, digest or writer order.

Check collection completeness before rotating files. In an isolated test
Vector 0.49.0 reported the same fingerprint for two files starting with the
same line and delivered only one. For distinct local files with stable device
and inode identities, we verified both files with this file source setting:

```yaml
fingerprint:
  strategy: device_and_inode
```

Test rotation, checkpoint restarts and inode reuse on your filesystem before
changing [Vector file identification](https://vector.dev/docs/reference/configuration/sources/file/).
Keep independent generation digests even when collection succeeds.

The builder verifies offsets, exact bytes and the digest before projecting
any rows from that generation. It accepts identical retries and rejects
gaps, overlaps and conflicting deliveries. A named but missing source still
fails. This offline option adds no proxy reads or new runtime flags.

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

### Verify an export inside the deployment

For the dedicated Vector reader, set `format` to `auto`, `events` to a
completed snapshot of `/var/lib/vector/order-events.ndjson`, and `path` to
the exact path such as `/sealed/app.0.jsonl`. Omit `source` and supply the
independent writer confirmation and file digest described above.

Run this check on the host holding the export. It prints only the canonical
archive digest on success and writes no archive. A successful check alone
does not authenticate the manifest or establish writer order.

```sh
python3 scripts/compat/order_archive.py publication.json --verify-only
```

As a deployment initialization step, use the expected **archive** digest
from a trusted release record. Never derive that expectation from the
unverified input in the same step. Mount the manifest and exports read-only.
Use a fresh private output directory shared with the proxy for each rollout.

```sh
set -eu
python3 scripts/compat/order_archive.py publication.json /run/order/archive.jsonl \
  --expected-sha256 "${ORDER_ARCHIVE_SHA256:?missing independent archive digest}"
```

Start the proxy only on success with `-log-order-history=true`,
`-log-order-archive=/run/order/archive.jsonl` and the same digest in
`-log-order-archive-sha256`. Repeat on every replica. An incomplete export
or digest mismatch blocks publication. Existing files are never replaced.
The reader does not hot-reload archives. Roll out a new immutable publication
when the input changes.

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

## Keep a compact order proof

If the sender can build a verified archive at publication time but cannot
retain a second copy of the messages, save a proof and its trusted SHA-256
instead. This offline option requires an exact export of the same rows
later. It cannot repair history for which no proof or original source exists.
The running proxy still needs the full restored archive.

1. Build the canonical archive with the manifest above. Record its printed
   digest as `ARCHIVE_SHA`. Assign a unique publication ID per tenant and
   generation set. Seal only after confirming the writer order.

   ```sh
   python3 scripts/compat/order_proof.py order.jsonl order.proof \
     --publication team-a-20261201-01 --sha256 "$ARCHIVE_SHA" --seal-field seq
   ```

   Keep the printed proof digest as `PROOF_SHA` in trusted deployment
   configuration bound to that publication. Anyone able to replace both
   the proof and its expected digest can substitute a different history.
   Keep the original archive digest for deployment. Test a restore before
   expiring any source files.

2. Export the entire settled publication and normalize it to the same
   JSONL group format as the archive. Group by tenant, stream labels and
   nanosecond. Each group and its entries may arrive in any order. Preserve
   exact message text, metadata defaults, stream aliases and label case.
   Raw VictoriaLogs query output needs this mapping before use. For example,
   a single group with two entries can be supplied as one line.

   ```json
   {"tenant":"team-a","stream":{"app":"demo"},"timestamp":"1796126400000000001","entries":[{"line":"second","metadata":{"key":"fixed"}},{"line":"first","metadata":{"key":"fixed"}}]}
   ```

3. Restore to a new file. Use the proof digest from step 1.

   ```sh
   python3 scripts/compat/order_proof.py unordered.jsonl restored.jsonl \
     --publication team-a-20261201-01 --sha256 "$PROOF_SHA" --restore-proof order.proof
   ```

   The tool publishes the file only if every byte matches the original
   archive digest. Use that original digest with the archive settings
   below on every replica. On failure keep the current file and investigate
   missing groups, duplicate rows, late writes or changed labels.

For a complete, unique top-level unsigned JSON position field, the proof
stores no per-entry order. The sender must already agree with those
positions. For other ties it stores a permutation of canonical entries.
This also works for plain text. The proof includes group order and the
publication ID. It contains no message text but reveals information about
group sizes and ordering. Protect it like the archive. The export and proof
are each bounded to 64 MiB. The tool materializes the groups in memory.

### Recover from partial sender history

Use this offline mode only if a trusted publication record already contains
the SHA-256 of the **complete** canonical archive. That archive must have
been written in ascending byte order of the canonical JSON keys
`[tenant,timestamp,stream]` (timestamp is a string). If the original used
another group order, use a compact proof retaining that order instead.

Prepare a complete normalized export as in step 2. Supply a separate JSON
document containing the publication ID, the trusted top-level JSON field
name, and the complete original sender groups for every tie where that
field is missing, invalid or duplicated. For example:

```json
{
  "publication": "team-a-20261201-01",
  "field": "seq",
  "groups": [{
    "tenant": "team-a",
    "timestamp": "1796126400000000001",
    "stream": {"app": "demo"},
    "entries": [
      {"line": "first", "metadata": {"key": "fixed"}},
      {"line": "second", "metadata": {"key": "fixed"}}
    ]
  }]
}
```

```sh
python3 scripts/compat/order_proof.py unordered.jsonl restored.jsonl \
  --publication team-a-20261201-01 --sha256 "$ARCHIVE_SHA" \
  --restore-partial retained.json
```

The builder compares retained groups with the current entries including
metadata. It orders other ties by unique unsigned writer positions and
checks the entire result against the independent archive digest before
publication. Missing, changed or unnecessary groups fail recovery. Each
input is limited to 64 MiB. Keep retained messages private.

A running proxy keeps verified fingerprints in memory. A restart requires
the pinned archive again. The disk and peer indexes can accelerate checks
but cannot replace the archive. If both writer order and the original
evidence have been lost, do not manufacture a digest from a VL replay.

### Distribute a proof instead of retained messages

After verifying the prerequisites for partial recovery, create the same
compact proof as a full seal without writing a full sender archive to disk:

```sh
python3 scripts/compat/order_proof.py unordered.jsonl order.proof \
  --publication team-a-20261201-01 --sha256 "$ARCHIVE_SHA" \
  --compact-partial retained.json
```

Record the printed proof digest separately from the original archive digest.
Verify a restore before expiring any retained rows. The proof still reveals
group sizes and relative positions. It does not contain messages. Each
installation needs the same complete normalized export, although row and
group ordering may differ. Never apply a proof to another backend or tenant
without independent confirmation of the exact publication.

The [Helm recovery example](../examples/helm/order-recovery.yaml) uses an
init container to restore and verify the archive before each replica starts.
Build the helper from this checkout and publish it through your image pipeline:

```sh
docker build -f scripts/compat/order-init.Dockerfile -t "$ORDER_INIT_IMAGE" scripts/compat
```

1. Pin the published image digest in the example. Replace the publication
   ID and both digests from the trusted deployment record.
2. In each target namespace provision a read-only claim with `groups.jsonl`
   and a versioned immutable Secret with key `order.proof`. Use a separate
   read-only volume for proofs too large for a Secret. Restrict access to
   the workload. Grant UID 65534 read access to both inputs and write access
   to the private output directory. Set resource limits for your export size.
3. Apply the values through your normal release pipeline. Update names and
   pins together on rotation. Each pod writes a local archive into an
   emptyDir mounted read-only by the proxy. The proxy checks the independent
   archive digest again. With `--reuse-verified` an init retry rechecks the
   proof, export and existing file before reusing it. It cannot replace a
   mismatched file. Correct the inputs and recreate the pod on failure.

### Stage one publication in several clusters

Run the distributor on a trusted deployment host with `kubectl` and an
explicit target list. Each target is a kubeconfig context followed by
`/` and a namespace. Use protected kubeconfig files and verify target
identities first. Only the compact proof travels to the clusters. Each site
must already have the complete normalized export for the same publication.
Keep raw logs, credentials and trusted digest records out of the proof.

```sh
set -eu
python3 scripts/compat/order_distribute.py order.proof \
  --publication team-a-20261201-01 --proof-sha256 "$PROOF_SHA" \
  --archive-sha256 "$ARCHIVE_SHA" --target east/logs --target west/logs
```

By default this validates the proof and target syntax offline and prints
the planned Secret name. Append `--send` to create the immutable Secret
in each namespace and check its contents by reading it back. The tool
uses the first 48 hex digits of the proof digest in the name and checks
the entire payload. It accepts a matching retry and never updates or
deletes existing objects. A failed create can still succeed as a retry
if readback confirms an identical, immutable object.

Grant only the required Secret create and get access in dedicated namespaces.
Use protected transport and restrict read access. See the Kubernetes
[Secret guide](https://kubernetes.io/docs/concepts/configuration/secret/).
For proofs above 1 MiB use a read-only volume. The distributor does not
grant access to VL, deploy workloads or transfer normalized exports.

Staging is sequential. A failure can leave earlier targets staged. Stop
the rollout on any nonzero exit, correct the failure and rerun the same
command. Only after every target reports `verified`, use the printed name
in `extraVolumes[].secret.secretName` in the Helm example. Keep the prior
Secret until every replica has been checked and the rollback window closes.
The init container independently checks the local export against the proof.
Retain the publication records outside the pods.

## Deploy and verify

Mount the same read-only archive on each replica and supply its expected
digest independently. Helm example:

```yaml
# The existing claim contains order.jsonl at its root.
extraVolumes:
  - name: writer-order
    persistentVolumeClaim:
      claimName: sealed-log-order
      readOnly: true
extraVolumeMounts:
  - name: writer-order
    mountPath: /etc/proxy/order
    readOnly: true
extraArgs:
  log-order-history: "true"
  log-order-archive: /etc/proxy/order/order.jsonl
  log-order-archive-sha256: "<archive digest from the deployment record>"
```

When an order mode is enabled, check the `log order settings` startup
record on every replica. Compare the source booleans and page budget.
This reports configuration only. It cannot certify the writer order.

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

## Automatic checks for historical windows

No cutover date is required. With a trusted JSON field configured, the
first eligible read checks the requested window only. For a complete
historical group of tied samples where every message lacks the field,
the proxy remembers that observation in local memory for up to one
second. Other first and last projections of the same selector and window
can go straight to ordinary evaluation. The proxy stores no messages or
sample values in this entry. Different tenants, windows and deletion
generations are isolated. Recent windows, incomplete pages, mixed field
presence and invalid positions cannot create this entry.

If data is replaced outside the proxy during that second, the ordinary
evaluator can still be selected until the observation expires. A request
with Cache-Control bypasses this observation. Normal response caching
has its own lifetime. Absent positions cannot recover the writer order.

## Long instant first and last queries

For eligible JSON unwrap queries the proxy can verify several timestamps
from one stream. Each timestamp in a multi-group archive must match the
current tenant, labels, messages and metadata. Use an empty tenant string
for single-tenant mode when the proxy does not resolve an organization.
Archive-only verification uses the sender order. A JSON field alone
cannot prove order where that field is missing, invalid or duplicated.

With the full 65-page verification setting and sufficient tenant and
manual row budgets, a long selector count also requests the latest
timestamp. For 65–128 rows the proxy can split immediately before that
timestamp. Each read must fit 64 rows plus an overflow check. Both reads
share one response byte budget. Concurrent lookbacks can share
the newest read when the exact partition, scope and budgets match.
Each lookback counts independently and reads its own older interval.
A completed read cannot authorize reuse by a later request. The count alone never proves order.
If either read is incomplete, the stream changes or totals disagree,
the ordinary evaluator handles the query. A changed population with
the same count cannot be detected by the count alone. These reads
do not provide snapshot isolation across concurrent writes.

## Skip probes before positions existed

Leave `-log-order-metric-since` unset unless you know a lower bound on
the **event timestamp** of every positioned entry across all tenants.
A deployment date alone is unsafe. A replay, backfill, delayed shipment
or clock skew can put an older timestamp on a newly positioned event.
A boundary set too late bypasses valid evidence and can change first or
last values. When in doubt, omit it.

For example, if no positioned event can precede midnight UTC on January
1, 2026, apply the same settings on every replica.

```yaml
extraArgs:
  log-order-history: "true"
  log-order-json-field: "seq"
  log-order-metric-since: "2026-01-01T00:00:00Z"
```

For supported first/last metrics, an instant or effective range end
strictly before this timestamp uses ordinary evaluation. Historical ties
remain ambiguous. At the boundary and across it, the proxy still checks
the entire eligible window. No absence is learned from a missing field.
This option leaves log reads unchanged and cannot be combined with an
archive. Remove the setting to resume probing every eligible window.
