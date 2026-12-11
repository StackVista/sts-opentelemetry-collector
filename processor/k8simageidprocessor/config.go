package k8simageidprocessor

import (
	"errors"
	"fmt"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	authTypeServiceAccount = "serviceAccount"
	authTypeKubeConfig     = "kubeConfig"
	authTypeNone           = "none"
)

// Config configures the container image ID processor.
type Config struct {
	// AuthType is serviceAccount, kubeConfig or none, as for k8sattributes.
	AuthType string `mapstructure:"auth_type"`
	// NodeName limits the watch to the Pods on one node.
	NodeName               string        `mapstructure:"node_name"`
	WaitForMetadata        bool          `mapstructure:"wait_for_metadata"`
	WaitForMetadataTimeout time.Duration `mapstructure:"wait_for_metadata_timeout"`
	PodDeleteGracePeriod   time.Duration `mapstructure:"pod_delete_grace_period"`
}

func (cfg *Config) Validate() error {
	switch cfg.AuthType {
	case authTypeServiceAccount, authTypeKubeConfig, authTypeNone:
	default:
		return fmt.Errorf("auth_type must be %s, %s or %s", authTypeServiceAccount, authTypeKubeConfig, authTypeNone)
	}
	if cfg.NodeName == "" {
		return errors.New("node_name must be set")
	}
	if cfg.WaitForMetadataTimeout < 0 {
		return errors.New("wait_for_metadata_timeout must not be negative")
	}
	if cfg.PodDeleteGracePeriod < 0 {
		return errors.New("pod_delete_grace_period must not be negative")
	}
	return nil
}

func newClientset(cfg *Config) (kubernetes.Interface, error) {
	var restConfig *rest.Config
	var err error
	switch cfg.AuthType {
	case authTypeKubeConfig:
		restConfig, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{}).ClientConfig()
	case authTypeServiceAccount:
		restConfig, err = rest.InClusterConfig()
	default:
		restConfig = &rest.Config{}
	}
	if err != nil {
		return nil, fmt.Errorf("cannot create the Kubernetes client configuration: %w", err)
	}
	return kubernetes.NewForConfig(restConfig)
}
