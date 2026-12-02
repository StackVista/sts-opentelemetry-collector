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

## Querying `archive-schema-v1`

Files contain the hot fact columns (`Timestamp`, `ServiceName`, `Body`, `SeverityText`,
`TraceId`, `EventName`, and others). Each row also contains its resource attributes.
Use the same typed maps as the hot exporter:

| Attribute location | Parquet columns |
| --- | --- |
| Resource | `ResourceStrings`, `ResourceInts`, `ResourceDoubles`, `ResourceBools`, `ResourceOther` |
| Instrumentation scope | `ScopeStrings`, `ScopeInts`, `ScopeDoubles`, `ScopeBools`, `ScopeOther` |
| Log record | `Strings`, `Ints`, `Doubles`, `Bools`, `Other` |

```sql
SELECT Timestamp, SeverityText, Body, ResourceStrings['container.id'] AS container
FROM file('data-000000.parquet', Parquet)
WHERE ResourceStrings['k8s.namespace.name'] = 'kube-system'
  AND ResourceStrings['container.id'] = 'fixture-container'
ORDER BY Timestamp;
```

Use `mapContains` to distinguish a missing key from a present empty string, zero or false.
String messages are in `Body`. Structured bodies and complex attributes use the same OTLP
AnyValue JSON as the hot table (`BodyOther` and the `Other` maps). `Timestamp` uses source time, then
observed time. `TimestampSource = 'missing'` identifies records with neither clock. Receipt time
is available as `IngestedAt`. Raw nanosecond columns preserve the original clock values.

The fact columns follow `otel_logs_v1` in StackState's `OtelLogsSchema.scala`. The typed
maps from `otel_logs_resources_v1` (`ResourceSchema.scala`) are stored inline with the
`Resource` prefix. Maps preserve the supplied attributes after credential removal, including
a missing, empty or non-string `service.name`. `ServiceName` supplies `unknown_service` in
those cases. `ResourceRef` follows the hot writer's normalized hash for hot-admissible resources.

`ResourceEntityRefs` stores each OTLP entity reference with its type, schema URL and key lists.
`ResourceSchemaUrl`, `ScopeSchemaUrl`, `ResourceDroppedAttributesCount`,
`ScopeDroppedAttributesCount`, and `DroppedAttributesCount` retain the OTLP envelope metadata.
`Flags` and `OriginalSeverityNumber` retain the supplied values; `TraceFlags` contains the low
byte, and `SeverityNumber` maps unrecognized values to zero as in hot storage. `source_unix_nano`
and `observed_unix_nano` retain the full unsigned clocks. `BodyOther` distinguishes an explicitly
empty string from an unset body. The file stores one selected log per row; it does not store
transport credentials, request framing, or empty resource/scope groups.

ClickHouse reads `TimestampSource` as `String`, `SeverityNumber` and `TraceFlags` as `UInt32`,
and `ResourceRef` as `FixedString(16)`. The [sample file](testdata/archive-schema-v1.parquet)
contains a matching row for the query above. `batch_id` and `ordinal` identify an occurrence.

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
