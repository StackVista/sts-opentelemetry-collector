# Cold ingestion qualification

Run from the repository root with Go, Python 3 and the product ClickHouse CLI on
`PATH`. Use `--clickhouse /path/to/clickhouse` to select a specific binary.

```sh
go install go.opentelemetry.io/collector/cmd/builder@v0.164.0
GOWORK=off builder --config test/ingestion/builder.yaml
go -C extension/stsarchiveparquetencoding build -o ../../test/ingestion/bin/otlp-fixture ./cmd/otlpfixture
python3 test/ingestion/qualify.py \
  --collector test/ingestion/bin/cold-ingest-collector \
  --grpc-client test/ingestion/bin/otlp-fixture
```

The harness sends synthetic logs through OTLP/HTTP and OTLP/gRPC. It uses
loopback endpoints and synthetic credentials. Three individual OTLP requests
must produce one Parquet file in `<prefix>/<UTC date>/data-logs_<uuidv7>.parquet`.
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
  --collector test/ingestion/bin/cold-ingest-collector \
  --grpc-client test/ingestion/bin/otlp-fixture \
  --clickhouse-native tcp://127.0.0.1:19000 \
  --clickhouse-http http://127.0.0.1:18123 \
  --output /tmp/cold-ingestion-evidence
```

The ClickHouse test uses the exporter's normal queue and polls the log table for
each record while the S3 fault is active. Synthetic test rows remain in the
local database. The loopback OTLP hot fixture also checks that a synchronous
hot error reaches the caller while the cold archive succeeds.

The native agent case appends individual records during a destination outage
until its persistent exporter queue fills. It verifies retryable saturation,
forces SIGKILL and withholds the input file during restart. An admitted record
must reach the recovered destination from the persistent queue before the test
restores the file and waits for every remaining record, including those previously
rejected at admission. Accepted duplicates are permitted. Node-local retained
disk is required; permanent disk loss and invalid/oversized records remain
unsupported. The agent removes admitted records from its queue after platform
acceptance. Cold archive writes happen asynchronously and can be lost.

Logs and `results.json` go under `--output`, or a temporary directory. The
qualification binary contains both agent and server test components; shipped
distribution registration remains in the two root builder manifests.
Use `--collector <full-server> --agent-collector <full-agent>` to qualify the
separate shipped distributions, or `--platform-only` to skip agent replay.
