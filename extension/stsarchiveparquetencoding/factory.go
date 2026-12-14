package stsarchiveparquetencoding

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension"
)

func NewFactory() extension.Factory {
	return extension.NewFactory(component.MustNewType("stsarchiveparquet"),
		func() component.Config { return &struct{}{} }, createExtension, component.StabilityLevelDevelopment)
}

func createExtension(_ context.Context, settings extension.Settings, _ component.Config) (extension.Extension, error) {
	meter := settings.MeterProvider.Meter("stsarchiveparquet")
	counter, err := meter.Int64Counter("stsarchiveparquet.rejected_log_records")
	if err != nil {
		return nil, err
	}
	return parquetEncoding{rejected: counter}, nil
}
