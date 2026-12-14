package k8simageidprocessor

import (
	"errors"
	"time"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

// Config configures the container image ID processor. The kubelet settings
// match kubeletpodspec's.
type Config struct {
	kubelet.ClientConfig `mapstructure:",squash"`
	Timeout              time.Duration `mapstructure:"timeout"`
	RefreshInterval      time.Duration `mapstructure:"refresh_interval"`
	// WaitForMetadata fails the start unless a /pods fetch succeeds within
	// WaitForMetadataTimeout.
	WaitForMetadata        bool          `mapstructure:"wait_for_metadata"`
	WaitForMetadataTimeout time.Duration `mapstructure:"wait_for_metadata_timeout"`
	PodDeleteGracePeriod   time.Duration `mapstructure:"pod_delete_grace_period"`
}

func (cfg *Config) Validate() error {
	if err := cfg.ClientConfig.Validate(); err != nil {
		return err
	}
	if cfg.Timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	if cfg.RefreshInterval <= 0 {
		return errors.New("refresh_interval must be positive")
	}
	if cfg.WaitForMetadataTimeout < 0 {
		return errors.New("wait_for_metadata_timeout must not be negative")
	}
	if cfg.PodDeleteGracePeriod < 0 {
		return errors.New("pod_delete_grace_period must not be negative")
	}
	return nil
}
