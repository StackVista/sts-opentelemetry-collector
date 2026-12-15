package kubeletpodspecreceiver

import (
	"errors"
	"time"

	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

// Config configures the Agent V2-compatible kubelet pod metrics receiver.
type Config struct {
	scraperhelper.ControllerConfig `mapstructure:",squash"`
	kubelet.ClientConfig           `mapstructure:",squash"`
	// PodExpirationDuration is Agent V2's kubernetes_pod_expiration_duration:
	// finished pods whose containers all ended longer ago are dropped and
	// counted in kubernetes.pods.expired. Zero keeps them.
	PodExpirationDuration time.Duration `mapstructure:"pod_expiration_duration"`
}

func (cfg *Config) Validate() error {
	if err := cfg.ControllerConfig.Validate(); err != nil {
		return err
	}
	if err := cfg.ClientConfig.Validate(); err != nil {
		return err
	}
	if cfg.Timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	if cfg.PodExpirationDuration < 0 {
		return errors.New("pod_expiration_duration must not be negative")
	}
	return nil
}
