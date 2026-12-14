package kubeletsummaryreceiver

import (
	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

// Config configures the Agent V2-compatible kubelet summary receiver.
type Config struct {
	scraperhelper.ControllerConfig `mapstructure:",squash"`
	kubelet.ClientConfig           `mapstructure:",squash"`
}

func (cfg *Config) Validate() error {
	if err := cfg.ControllerConfig.Validate(); err != nil {
		return err
	}
	return cfg.ClientConfig.Validate()
}
