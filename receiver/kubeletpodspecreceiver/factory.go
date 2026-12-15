package kubeletpodspecreceiver

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/scraper"
	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

const typeStr = "kubeletpodspec"

// NewFactory creates the Agent V2-compatible kubelet pod metrics receiver.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		component.MustNewType(typeStr),
		createDefaultConfig,
		receiver.WithMetrics(createMetricsReceiver, component.StabilityLevelDevelopment),
	)
}

func createDefaultConfig() component.Config {
	controller := scraperhelper.NewDefaultControllerConfig()
	controller.CollectionInterval = 15 * time.Second
	controller.Timeout = 10 * time.Second
	return &Config{
		ControllerConfig:      controller,
		ClientConfig:          kubelet.NewDefaultClientConfig(),
		PodExpirationDuration: 15 * time.Minute,
	}
}

func createMetricsReceiver(
	_ context.Context, set receiver.Settings, config component.Config, next consumer.Metrics,
) (receiver.Metrics, error) {
	cfg, ok := config.(*Config)
	if !ok {
		return nil, errors.New("invalid kubelet pod metrics receiver configuration")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := newPodScraper(cfg, kubelet.DefaultServiceAccount(), set.Logger)
	scrp, err := scraper.NewMetrics(s.scrape, scraper.WithStart(s.start), scraper.WithShutdown(s.shutdown))
	if err != nil {
		return nil, err
	}
	return scraperhelper.NewMetricsController(&cfg.ControllerConfig, set, next,
		scraperhelper.AddMetricsScraper(component.MustNewType(typeStr), scrp))
}
