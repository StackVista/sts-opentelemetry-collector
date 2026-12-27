module github.com/stackvista/sts-opentelemetry-collector/extension/stsarchiveparquetencoding

go 1.27.5

require (
	github.com/google/uuid v1.6.0
	github.com/parquet-go/parquet-go v0.34.0
	github.com/stackvista/sts-opentelemetry-collector/exporter/clickhousestsexporter v0.0.0
	go.opentelemetry.io/collector/component v1.73.0
	go.opentelemetry.io/collector/extension v1.73.0
	go.opentelemetry.io/collector/pdata v1.73.0
	go.opentelemetry.io/collector/pdata/xpdata v0.167.0
	go.opentelemetry.io/otel/metric v1.48.0
	google.golang.org/grpc v1.86.0
)

require (
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/hashicorp/go-version v1.9.0 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.3-0.20250322232337-35a7c28c31ee // indirect
	github.com/parquet-go/bitpack v1.1.1 // indirect
	github.com/parquet-go/jsonlite v1.5.7 // indirect
	github.com/pierrec/lz4/v4 v4.1.35 // indirect
	github.com/twpayne/go-geom v1.6.1 // indirect
	go.opentelemetry.io/collector/featuregate v1.73.0 // indirect
	go.opentelemetry.io/collector/internal/componentalias v0.167.0 // indirect
	go.opentelemetry.io/otel v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.28.0 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/stackvista/sts-opentelemetry-collector/exporter/clickhousestsexporter => ../../exporter/clickhousestsexporter
