# Log archive Parquet encoding

The `stsarchiveparquet` extension encodes each batch of selected OTLP logs into
one `archive-schema-v1` Parquet file. For hot and cold ingestion together, use the
`forward` connector to feed ClickHouse and a separate archive pipeline. Keep the
existing OTLP receiver and ClickHouse exporter settings for your installation.
Remove the transport key before `forward` so both exporters compute `ResourceRef`
from the same attributes and the ID remains stable when the key rotates.

```yaml
receivers:
  otlp:
    protocols:
      grpc: {}
      http: {}
connectors:
  forward: {}
processors:
  resource/removeStsApiKey:
    attributes:
      - key: sts_api_key
        action: delete
  batch/logArchive:
    timeout: 2s
    send_batch_size: 512
    send_batch_max_size: 512
extensions:
  stsarchiveparquet: {}
exporters:
  clickhousests:
    endpoint: tcp://clickhouse.example.org:9000
    database: otel
    create_resources_table: false
    create_traces_table: false
  awss3/logs:
    encoding: stsarchiveparquet
    encoding_file_extension: parquet
    sending_queue:
      enabled: true
      block_on_overflow: false
      wait_for_result: false
    s3uploader:
      region: eu-west-1
      s3_bucket: example-log-archive
      s3_prefix: installations/example-installation/logs
      s3_partition_timezone: UTC
      s3_partition_format: "%Y-%m-%d/%H"
      file_prefix: data-
      unique_key_func_name: uuidv7
service:
  extensions: [stsarchiveparquet]
  pipelines:
    logs:
      receivers: [otlp]
      processors: [resource/removeStsApiKey]
      exporters: [forward]
    logs/hot:
      receivers: [forward]
      exporters: [clickhousests]
    logs/archive:
      receivers: [forward]
      processors: [batch/logArchive]
      exporters: [awss3/logs]
```

The archive batch processor hands records to the S3 exporter asynchronously. If the
S3 queue fills, the archive batch can be lost. The queue error stays in the archive
pipeline, so it does not cause the OTLP client to retry logs already accepted by ClickHouse.

The S3 exporter owns the sending queue, batching, object names and uploads.
An empty batch or one containing only filtered or rejected records produces no object.
Invalid resource or scope attributes reject the eligible records in that group. Invalid record
attributes or bodies reject that record. The `stsarchiveparquet.rejected_log_records` counter
counts these rejections. Valid records in the same batch are still archived. Each nonempty encoding
gets a fresh batch UUID and a UTC `IngestedAt` clock shared by its rows.
`IngestedAt` records when the archive worker encoded the batch, after any queue
wait. A replay can create another occurrence of the same records.

The writer reuses a buffer of up to 512 projected rows and writes one Snappy-compressed
Parquet file per archive batch. For `ResourceStrings` it samples up to
16 string attributes at each of up to 64 record positions spread across the input,
skipping excluded records and credential keys. It chooses
dictionary encoding for keys and values independently when repeated strings
in the sample save enough bytes to cover the estimated dictionary overhead.

The archive excludes Cluster Observer object and snapshot records identified by
the receiver scope, event domain and record attributes. An application EventName
alone never excludes a log. Kubernetes Event objects remain eligible for upstream
event routing. The encoder removes `sts_api_key`, `client_sts_api_key`, `server_sts_api_key`,
authorization/proxy authorization, API-key and transport tenant attributes
recursively from resource, scope, record and structured body maps. Keys are
case insensitive and hyphens normalize to underscores. The same credential names are removed
under `http.request.header.` and `http.response.header.`. Hot and cold storage use the same text representation for cluster and namespace names,
so numeric `42` and string `"42"` produce the same access label. If a structured namespace
contains a credential key, only the cluster label is emitted. If the cluster contains one,
neither label is emitted.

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
FROM file('archive-schema-v1.parquet', Parquet)
WHERE ResourceStrings['k8s.namespace.name'] = 'kube-system'
  AND ResourceStrings['container.id'] = 'fixture-container'
ORDER BY Timestamp;
```

Use `mapContains` to distinguish a missing key from a present empty string, zero or false.
String messages are in `Body`. Structured bodies and complex attributes use the same OTLP
AnyValue JSON as the hot table (`BodyOther` and the `Other` maps). `Timestamp` uses source time, then
observed time. `TimestampSource = 'missing'` identifies records with neither clock. Raw nanosecond columns preserve the original clock values.

The fact columns follow `otel_logs_v1` in StackState's `OtelLogsSchema.scala`. The typed
maps from `otel_logs_resources_v1` (`ResourceSchema.scala`) are stored inline with the
`Resource` prefix. Maps preserve the supplied attributes after credential removal, including
a missing, empty or non-string `service.name`. `ServiceName` supplies `unknown_service` in
those cases. For hot-admissible resources, `ResourceRef` uses the hot writer's normalized
attributes before archive redaction. Earlier v1 files can have a different `ResourceRef`
for resources whose attributes were redacted.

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

## Local qualification

Run `go test ./...` in this module to check the schema, typed values, credential
removal and topology exclusion. Regenerate the frozen sample only when intended
with `UPDATE_ARCHIVE_FIXTURE=1 go test -run TestQueryableParquetFixture`.
See [OTLP ingestion qualification](../../test/ingestion/README.md) for delivery tests.
