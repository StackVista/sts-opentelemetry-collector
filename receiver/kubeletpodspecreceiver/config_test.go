package kubeletpodspecreceiver //nolint:testpackage // Validates unexported defaults.

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/confmap"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

func TestDefaultConfig(t *testing.T) {
	cfg, ok := createDefaultConfig().(*Config)
	require.True(t, ok)
	assert.Equal(t, kubelet.AuthTypeServiceAccount, cfg.AuthType)
	assert.Equal(t, 15*time.Second, cfg.CollectionInterval)
	assert.Equal(t, 10*time.Second, cfg.Timeout)
	assert.Equal(t, 15*time.Minute, cfg.PodExpirationDuration)
	assert.Empty(t, cfg.Endpoint)
	assert.False(t, cfg.InsecureSkipVerify)
	require.NoError(t, cfg.Validate())
}

func TestConfigValidate(t *testing.T) {
	for name, mutate := range map[string]func(*Config){
		"unknown auth type":            func(c *Config) { c.AuthType = "tls" },
		"zero interval":                func(c *Config) { c.CollectionInterval = 0 },
		"negative timeout":             func(c *Config) { c.Timeout = -time.Second },
		"zero timeout":                 func(c *Config) { c.Timeout = 0 },
		"negative pod expiration":      func(c *Config) { c.PodExpirationDuration = -time.Second },
		"endpoint with another scheme": func(c *Config) { c.Endpoint = "ftp://node:10250" },
		"endpoint without a host":      func(c *Config) { c.Endpoint = "https://" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg, _ := createDefaultConfig().(*Config)
			mutate(cfg)
			assert.Error(t, cfg.Validate())
		})
	}
}

func TestConfigUnmarshal(t *testing.T) {
	cfg, _ := createDefaultConfig().(*Config)
	require.NoError(t, confmap.NewFromStringMap(map[string]any{
		"collection_interval":     "30s",
		"endpoint":                "https://10.0.0.11:10250",
		"auth_type":               "none",
		"ca_file":                 "/etc/kubelet/ca.crt",
		"insecure_skip_verify":    true,
		"pod_expiration_duration": "0s",
	}).Unmarshal(cfg))
	require.NoError(t, cfg.Validate())
	assert.Equal(t, 30*time.Second, cfg.CollectionInterval)
	assert.Equal(t, "https://10.0.0.11:10250", cfg.Endpoint)
	assert.Equal(t, kubelet.AuthTypeNone, cfg.AuthType)
	assert.Equal(t, "/etc/kubelet/ca.crt", cfg.CAFile)
	assert.True(t, cfg.InsecureSkipVerify)
	assert.Zero(t, cfg.PodExpirationDuration)
	assert.Equal(t, 10*time.Second, cfg.Timeout, "an unset timeout keeps its default")
}
