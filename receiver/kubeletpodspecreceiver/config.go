package kubeletpodspecreceiver

import (
	"errors"
	"fmt"
	"net/url"
	"time"

	"go.opentelemetry.io/collector/scraper/scraperhelper"
)

const (
	authTypeServiceAccount = "serviceAccount"
	authTypeNone           = "none"
)

// Config configures the Agent V2-compatible kubelet pod metrics receiver.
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
	// PodExpirationDuration is Agent V2's kubernetes_pod_expiration_duration:
	// finished pods whose containers all ended longer ago are dropped and
	// counted in kubernetes.pods.expired. Zero keeps them.
	PodExpirationDuration time.Duration `mapstructure:"pod_expiration_duration"`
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
	if cfg.PodExpirationDuration < 0 {
		return errors.New("pod_expiration_duration must not be negative")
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
