package filenrreceiver

import (
	"fmt"
	"os"

	"go.opentelemetry.io/collector/scraper/scraperhelper"
)

// Config configures the Agent V2-compatible file handle receiver.
type Config struct {
	scraperhelper.ControllerConfig `mapstructure:",squash"`
	// RootPath is the host's root directory, as hostmetrics' root_path:
	// file-nr is read from <root_path>/proc unless HOST_PROC is set.
	RootPath string `mapstructure:"root_path"`
}

func (cfg *Config) Validate() error {
	if err := cfg.ControllerConfig.Validate(); err != nil {
		return err
	}
	if cfg.RootPath == "" || cfg.RootPath == "/" {
		return nil
	}
	if _, err := os.Stat(cfg.RootPath); err != nil {
		return fmt.Errorf("invalid root_path: %w", err)
	}
	return nil
}
