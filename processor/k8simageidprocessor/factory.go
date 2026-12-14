package k8simageidprocessor

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/collector/processor/processorhelper"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

const typeStr = "k8simageid"

// NewFactory creates the container image ID processor.
func NewFactory() processor.Factory {
	return processor.NewFactory(
		component.MustNewType(typeStr),
		createDefaultConfig,
		processor.WithMetrics(createMetricsProcessor, component.StabilityLevelDevelopment),
	)
}

func createDefaultConfig() component.Config {
	return &Config{
		ClientConfig:           kubelet.NewDefaultClientConfig(),
		Timeout:                10 * time.Second,
		RefreshInterval:        15 * time.Second,
		WaitForMetadataTimeout: 10 * time.Second,
		PodDeleteGracePeriod:   120 * time.Second,
	}
}

func createMetricsProcessor(
	ctx context.Context, set processor.Settings, config component.Config, next consumer.Metrics,
) (processor.Metrics, error) {
	cfg, ok := config.(*Config)
	if !ok {
		return nil, errors.New("invalid container image ID processor configuration")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	p := newImageIDProcessor(cfg, kubelet.DefaultServiceAccount(), set.Logger)
	return processorhelper.NewMetrics(ctx, set, cfg, next, p.processMetrics,
		processorhelper.WithCapabilities(consumer.Capabilities{MutatesData: true}),
		processorhelper.WithStart(p.start),
		processorhelper.WithShutdown(p.shutdown))
}
