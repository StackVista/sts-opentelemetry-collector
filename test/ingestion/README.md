# Cold ingestion qualification

Run from the repository root with Go, Python 3 and the product ClickHouse CLI on
`PATH`. Use `--clickhouse /path/to/clickhouse` to select a specific binary.

```sh
mkdir -p test/ingestion/bin
docker build -t cold-ingestion-qualification .
container=$(docker create cold-ingestion-qualification)
docker cp "$container:/usr/bin/sts-opentelemetry-collector" test/ingestion/bin/
docker rm "$container"
go -C extension/stsarchiveparquetencoding build -o ../../test/ingestion/bin/otlp-fixture ./cmd/otlpfixture
python3 test/ingestion/qualify.py \
  --collector test/ingestion/bin/sts-opentelemetry-collector \
  --grpc-client test/ingestion/bin/otlp-fixture
```

The harness sends synthetic logs through OTLP/HTTP and OTLP/gRPC. It uses
loopback endpoints and synthetic credentials. Three individual OTLP requests
must produce one Parquet file in `<prefix>/<UTC upload date>/<hour>/data-logs_<uuidv7>.parquet`.
Every uploaded object is read with `clickhouse local` to check the row bodies,
batch identity, ordinals and removal of the transport credential. Reducing
the exporter's input byte budget splits the same three requests into three
individually readable files.

A blocked S3 PUT fills a two-request exporter queue. Every request must still
succeed and reach hot storage while the PUT is blocked, even after the cold
batch processor reports queue overflow. The test then releases the PUT and
checks which records reached S3. Another case fails one PUT with HTTP 503 and
checks both hot delivery and successful archival of a fresh request after S3
recovers.

For the actual ClickHouse hot exporter, supply an existing local database with
the log/resource/helper schema from the ClickHouse integration fixtures:

```sh
python3 test/ingestion/qualify.py \
  --collector test/ingestion/bin/sts-opentelemetry-collector \
  --grpc-client test/ingestion/bin/otlp-fixture \
  --clickhouse-native tcp://127.0.0.1:19000 \
  --clickhouse-http http://127.0.0.1:18123 \
  --output /tmp/cold-ingestion-evidence
```

The ClickHouse test uses the exporter's normal queue and polls the log table for
each record while the S3 fault is active. The HTTP aggregation case rotates the
resource transport key across three requests and compares each stored `ResourceRef`
with its Parquet row. All three IDs must match. Synthetic test rows remain in the
local database. The loopback OTLP hot fixture also checks that a synchronous
hot error reaches the caller while the cold archive succeeds.

Logs and `results.json` go under `--output`, or a temporary directory.
For a smaller local development build, install
`go.opentelemetry.io/collector/cmd/builder@v0.166.0` with `go install`, run
`GOWORK=off builder --config test/ingestion/builder.yaml`, and pass
`--collector test/ingestion/bin/cold-ingest-collector`.
