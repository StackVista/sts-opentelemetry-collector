# Cold ingestion qualification

From the repository root, build the local qualification distribution with the
pinned OCB:

```sh
go install go.opentelemetry.io/collector/cmd/builder@v0.164.0
builder --config test/ingestion/builder.yaml
go -C exporter/stslogarchiveexporter build -o ../../test/ingestion/bin/otlp-fixture ./cmd/otlpfixture
python3 test/ingestion/qualify.py \
  --collector test/ingestion/bin/cold-ingest-collector \
  --grpc-client test/ingestion/bin/otlp-fixture
```

The harness uses loopback HTTP/S3 fixtures and synthetic credentials only. It
requires only Python's standard library. It sends synthetic records through
the Collector's OTLP HTTP and gRPC receivers and holds an S3 PUT open while checking intake succeeds and hot storage
receives both the first record and a second record sent during the blocked PUT.
Releasing the PUT lets both archives complete. Separate cases fail data or
manifest PUTs with HTTP 503, check the affected records still reach hot storage,
and verify a fresh record produces an archive after S3 recovers. Each published
manifest must reference data with the expected record and checksum.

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
