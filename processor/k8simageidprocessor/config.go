package k8simageidprocessor

import (
	"errors"
	"fmt"
	"net/url"
	"time"
)

const (
	authTypeServiceAccount = "serviceAccount"
	authTypeNone           = "none"
)

// Config configures the container image ID processor. The kubelet settings
// match kubeletpodspec's.
type Config struct {
	// Endpoint is the kubelet URL. Empty uses https://$KUBE_NODE_IP:10250; a
	// URL without a scheme gets https.
	Endpoint string `mapstructure:"endpoint"`
	// AuthType is serviceAccount, which sends the pod's service account token,
	// or none.
	AuthType string `mapstructure:"auth_type"`
	// CAFile verifies the kubelet certificate, next to the system roots. With
	// serviceAccount it defaults to the service account CA.
	CAFile             string        `mapstructure:"ca_file"`
	InsecureSkipVerify bool          `mapstructure:"insecure_skip_verify"`
	Timeout            time.Duration `mapstructure:"timeout"`
	RefreshInterval    time.Duration `mapstructure:"refresh_interval"`
	// WaitForMetadata fails the start unless a /pods fetch succeeds within
	// WaitForMetadataTimeout.
	WaitForMetadata        bool          `mapstructure:"wait_for_metadata"`
	WaitForMetadataTimeout time.Duration `mapstructure:"wait_for_metadata_timeout"`
	PodDeleteGracePeriod   time.Duration `mapstructure:"pod_delete_grace_period"`
}

func (cfg *Config) Validate() error {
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
