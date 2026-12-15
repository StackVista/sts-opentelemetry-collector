# Typed trace writer comparison

Local regression check, 2026-12-15. This does not qualify production capacity or
concurrent ingestion.

The comparison invokes both real `TracesExporter.PushTraceData` implementations.
It uses ClickHouse `26.8.2.7-so3`, Go 1.27.5, legacy backend DDL and the complete
typed schema with their materialized views and indexes. Startup and DDL are
excluded. Each case has two warmups and eight measured 4,000-span batches,
alternating writer order. Merges are stopped in the disposable server.

The fixture has 32 resources, strings, integers, doubles, booleans, bytes, arrays,
scope attributes, events and links. The churn case changes a resource attribute
for every batch. Each writer acknowledges the same 80,000-span population per
run. Neither collector nor platform builds ran during measurement.

| Case | Run | Legacy median | Typed median | Typed change |
|---|---:|---:|---:|---:|
| Cached resources | 1 | 178.91 ms | 130.14 ms | -27.3% |
| Cached resources | 2 | 175.95 ms | 132.40 ms | -24.8% |
| Resource churn | 1 | 181.46 ms | 165.16 ms | -9.0% |
| Resource churn | 2 | 181.99 ms | 202.95 ms | +11.5% |

Medians average the two central samples. The first console report used the upper
central sample; the table corrects that reporting error from the recorded samples.
Cached-resource throughput improved consistently here. Churn varied enough that
these runs do not establish a stable regression or improvement; the second run
shows a measurable 11.5% cost that representative ingestion should investigate.

Schema sources:

- Typed snapshot: StackState `a39e807cd9bc81602596f6d823b8ba58a86e626f`,
  `stackstate-traces/src/test/resources/otel_spans_schema.sql`, SHA-256
  `1c4ef3df144e199a55c0dd1240d7558de6ae280389371b0a5840ef1cda3c99db`.
- Legacy output: `OtelSchema.Schema(None, "otel")`, database/migration bootstrap,
  `CreateOtelTracesTableV1`, `CreateFieldValuesTables`, `CreateOtelTracesTableV2`,
  `AddAuthScope` and the four seven-day retention statements. SHA-256
  `4b44bfb3dd2d1fa81c57f9c3e7477948d39d49a432c29d0ffe33c8bb5392fa0e`.

Run from the integration module with a freshly rendered legacy schema:

```sh
STACKSTATE_LEGACY_SPAN_SCHEMA_FILE=/path/to/legacy-schema.sql \
GOWORK=off go test -tags=integration -run '^TestTraceWriterComparison$' -v -count=1 ./...
```
