# Log archive exporter

`stslogarchive` adds a best-effort S3 copy to the server's existing hot logs
pipeline. It queues requests in memory and publishes them asynchronously.
Intake can succeed even when the archive queue is full or S3 is unavailable.

```yaml
exporters:
  stslogarchive/logs:
    bucket: example-log-archive
    region: eu-west-1
    prefix: installations/example-installation/logs
    # Optional S3-compatible endpoint:
    # endpoint: https://s3.example.org
    s3_force_path_style: false
    max_records_per_file: 20000
    max_bytes_per_file: 16777216
    max_concurrent_requests: 2
    timeout: 10s
```

Credentials use the standard AWS SDK credential chain. Set `prefix` to the complete archive root inside the bucket (default `logs`).
For a shared bucket, configure a distinct prefix per installation. Incoming
attributes never select the destination. The endpoint
cannot contain credentials. Writer access needs conditional `PutObject` and
`GetObject` on its prefix. No list, deletion, bucket creation or lifecycle
mutation is performed.

The queue holds up to 64 requests, including work in progress.
`max_concurrent_requests` controls how many workers can publish to S3 at once.
When the queue fills, the exporter drops the incoming archive copy. Each worker
has a per-attempt `timeout`, and retries are disabled by default. Monitor
`otelcol_exporter_enqueue_failed_log_records` for queue overflow and
`otelcol_exporter_send_failed_log_records` for worker failures, filtered to this
exporter. A Collector crash can lose unpublished requests in memory.

The exporter captures the receipt clock before enqueueing and assigns a fresh
UUID when publication starts. Selected records are encoded
into bounded files, sealed and read back as Parquet before upload. The writer
uses `If-None-Match: *` and SHA-256 for every object and reads each object back to
verify exact bytes. An identical pre-existing object or lost PUT response is
safe only after verification. It publishes and verifies the immutable JSON
manifest last. Failed writes may leave uncommitted objects. A later source replay gets another occurrence UUID.

Object keys use the UTC date when the archive exporter received the request.

```text
<prefix>/<yyyy-mm-dd>/<batch UUID>/
  data-000000.parquet
  manifest.json
```

The archive excludes Cluster Observer object and snapshot records identified by
the receiver scope, event domain and record attributes. An application EventName
alone never excludes a log. Kubernetes Event objects remain eligible for upstream
event routing. The exporter removes `sts_api_key`, `client_sts_api_key`, `server_sts_api_key`,
authorization/proxy authorization, API-key and transport tenant attributes
recursively from resource, scope, record and structured body maps. Keys are
case insensitive and hyphens normalize to underscores.

## Frozen `archive-schema-v1`

The independent fixture is
[`testdata/archive-schema-v1.parquet`](testdata/archive-schema-v1.parquet),
derived from [`testdata/otlp.json`](testdata/otlp.json).
Its immutable publication fixture is
[`testdata/archive-schema-v1.manifest.json`](testdata/archive-schema-v1.manifest.json).
Changing an existing physical schema or its interpretation requires a new schema
version. Hot ClickHouse DDL does not define this schema.

| Parquet field | Type | Meaning |
| --- | --- | --- |
| `schema_version`, `policy_version` | UTF8 string | `archive-schema-v1`, `logs-v1` |
| `batch_id` | UTF8 string | Accepted occurrence batch |
| `ordinal` | signed INT64 | Zero-based record occurrence within the batch |
| `ingested_unix_nano` | signed INT64 | Request receipt time, shared by every row in this attempt |
| `source_unix_nano`, `observed_unix_nano` | unsigned INT64 | Exact OTLP clocks; zero means absent |
| `query_unix_nano` | unsigned INT64 | Source clock, else observed; zero if both are missing |
| `query_time_source` | UTF8 string | `source`, `observed`, or `missing` |
| `event_name` | UTF8 string | Original application EventName |
| `auth_scope` | LIST of UTF8 strings | Existing resource cluster/namespace AuthScope semantics |
| `otlp` | BYTE_ARRAY | One-record OTLP `LogsData` protobuf, with embedded resource/scope |

The protobuf carrier preserves typed resource/scope/record attributes and body,
Int64 precision, Float64 bits, bytes, nested values and empties, source and
observed clocks, schema URLs, dropped counts, severity, full flags and binary
trace/span IDs. It is the authoritative envelope; the scalar columns are
explicit archive indexes. Missing query clocks stay missing. No ingestion-time
fallback is invented. No dependency on an expiring hot resource table is needed.
The existing hot writer skips records whose source and observed clocks are both
missing; this archive preserves them with `query_time_source: missing`.

The manifest's `schema_version`, `policy_version`, `batch_id`,
`ingested_unix_nano` and `rows` describe the batch. `files` names its complete
data set. Each entry has `key`, lowercase hex `sha256`, `bytes`, `rows`,
`min_query_unix_nano`, `max_query_unix_nano` and `missing_query_times`.
An empty selected population has an empty file list.

A manifest establishes publication of the listed files. Queue drops, worker
failures and restarts can leave gaps. Replaying an input creates a new batch and
can duplicate records.

## Local qualification

Run `go test ./...` in this module for immutable publication, lossless fixtures,
bounded chunks, saturation and ambiguous/failing writes. The frozen fixture
changes only with an explicit `UPDATE_ARCHIVE_FIXTURE=1` regeneration.

[`../../test/ingestion/README.md`](../../test/ingestion/README.md) describes real
OTLP ingestion qualification.
