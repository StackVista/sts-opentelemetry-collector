package kubeletsummaryreceiver

import (
	"fmt"
	"net/url"

	"go.opentelemetry.io/collector/scraper/scraperhelper"
)

const (
	authTypeServiceAccount = "serviceAccount"
	authTypeNone           = "none"
)

// Config configures the Agent V2-compatible kubelet summary receiver.
type Config struct {
	scraperhelper.ControllerConfig `mapstructure:",squash"`
	// Endpoint is the kubelet URL. Empty uses https://$KUBE_NODE_IP:10250; a
	// URL without a scheme gets https.
	Endpoint string `mapstructure:"endpoint"`
	// AuthType is serviceAccount, which sends the pod's service account token,
	// or none.
	AuthType string `mapstructure:"auth_type"`
	// CAFile verifies the kubelet certificate, next to the system roots. With
	// serviceAccount it defaults to the service account CA.
	CAFile             string `mapstructure:"ca_file"`
	InsecureSkipVerify bool   `mapstructure:"insecure_skip_verify"`
}

func (cfg *Config) Validate() error {
	if err := cfg.ControllerConfig.Validate(); err != nil {
		return err
	}
	switch cfg.AuthType {
	case authTypeServiceAccount, authTypeNone:
	default:
		return fmt.Errorf("auth_type must be %s or %s", authTypeServiceAccount, authTypeNone)
	}
	if cfg.Endpoint != "" {
		u, err := url.Parse(withScheme(cfg.Endpoint))
		if err != nil {
			return fmt.Errorf("invalid endpoint: %w", err)
		}
		if (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			return fmt.Errorf("endpoint %q must be an http or https URL", cfg.Endpoint)
		}
	}
	return nil
}
