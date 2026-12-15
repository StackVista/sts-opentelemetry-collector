// Package kubelet is the node collector components' kubelet connection,
// authenticated as kubeletstats does.
package kubelet

import (
	"fmt"
	"net/url"
	"strings"
)

const (
	AuthTypeServiceAccount = "serviceAccount"
	AuthTypeNone           = "none"
)

// ClientConfig is the kubelet connection settings. Components squash it into
// their config; the request timeout stays the component's own setting, as the
// scraper controller config already has a timeout key.
type ClientConfig struct {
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

// NewDefaultClientConfig authenticates with the service account.
func NewDefaultClientConfig() ClientConfig {
	return ClientConfig{AuthType: AuthTypeServiceAccount}
}

func (cfg *ClientConfig) Validate() error {
	switch cfg.AuthType {
	case AuthTypeServiceAccount, AuthTypeNone:
	default:
		return fmt.Errorf("auth_type must be %s or %s", AuthTypeServiceAccount, AuthTypeNone)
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

func withScheme(endpoint string) string {
	if strings.Contains(endpoint, "://") {
		return endpoint
	}
	return "https://" + endpoint
}
