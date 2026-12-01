package stslogarchiveexporter

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/pdata/plog"
)

func NewFactory() exporter.Factory {
	return exporter.NewFactory(component.MustNewType("stslogarchive"), createDefaultConfig,
		exporter.WithLogs(createLogsExporter, component.StabilityLevelDevelopment))
}

func createDefaultConfig() component.Config {
	retry := configretry.NewDefaultBackOffConfig()
	retry.Enabled = false
	return &Config{
		TimeoutConfig: exporterhelper.TimeoutConfig{Timeout: 10 * time.Second},
		Retry:         retry, Prefix: "logs",
		MaxRecordsPerFile: 20000, MaxBytesPerFile: 16777216, MaxConcurrentRequests: 2,
	}
}

func createLogsExporter(ctx context.Context, set exporter.Settings, cfg component.Config) (exporter.Logs, error) {
	c := cfg.(*Config) //nolint:forcetypeassert // Collector passes the factory's config type.
	if err := c.Validate(); err != nil {
		return nil, err
	}
	writer := &archiveWriter{cfg: *c}
	queue := exporterhelper.NewDefaultQueueConfig()
	queue.QueueSize = 64
	queue.NumConsumers = c.MaxConcurrentRequests
	queue.Batch = configoptional.None[exporterhelper.BatchConfig]()
	exp, err := exporterhelper.NewLogs(ctx, set, cfg, writer.pushLogs,
		exporterhelper.WithStart(writer.start),
		exporterhelper.WithTimeout(c.TimeoutConfig),
		exporterhelper.WithQueue(configoptional.Some(queue)),
		exporterhelper.WithRetry(c.Retry))
	if err != nil {
		return nil, err
	}
	return bestEffortExporter{exp}, nil
}

type receiptTimeKey struct{}

type bestEffortExporter struct{ exporter.Logs }

func (e bestEffortExporter) ConsumeLogs(ctx context.Context, logs plog.Logs) error {
	ctx = context.WithValue(ctx, receiptTimeKey{}, time.Now().UTC())
	err := e.Logs.ConsumeLogs(ctx, logs)
	// The helper has already counted and logged the dropped archive records.
	if errors.Is(err, exporterhelper.ErrQueueIsFull) {
		return nil
	}
	return err
}
