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

func createExtension(context.Context, extension.Settings, component.Config) (extension.Extension, error) {
	return parquetEncoding{}, nil
}
