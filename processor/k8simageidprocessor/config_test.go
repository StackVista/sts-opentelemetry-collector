package k8simageidprocessor //nolint:testpackage // Validates unexported defaults.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/processor/processortest"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

func TestDefaultConfig(t *testing.T) {
	cfg, ok := createDefaultConfig().(*Config)
	require.True(t, ok)
	assert.Equal(t, &Config{
		ClientConfig:           kubelet.NewDefaultClientConfig(),
		Timeout:                10 * time.Second,
		RefreshInterval:        15 * time.Second,
		WaitForMetadataTimeout: 10 * time.Second,
		PodDeleteGracePeriod:   120 * time.Second,
	}, cfg)
	require.NoError(t, cfg.Validate())
}

func TestConfigValidate(t *testing.T) {
	for name, mutate := range map[string]func(*Config){
		"unknown auth type":            func(c *Config) { c.AuthType = "kubeConfig" },
		"endpoint with another scheme": func(c *Config) { c.Endpoint = "ftp://node:10250" },
		"endpoint without a host":      func(c *Config) { c.Endpoint = "https://" },
		"zero timeout":                 func(c *Config) { c.Timeout = 0 },
		"zero refresh interval":        func(c *Config) { c.RefreshInterval = 0 },
		"negative wait timeout":        func(c *Config) { c.WaitForMetadataTimeout = -time.Second },
		"negative delete grace":        func(c *Config) { c.PodDeleteGracePeriod = -time.Second },
	} {
		t.Run(name, func(t *testing.T) {
			cfg, _ := createDefaultConfig().(*Config)
			require.NoError(t, cfg.Validate())
			mutate(cfg)
			assert.Error(t, cfg.Validate())
		})
	}
}

func TestConfigUnmarshal(t *testing.T) {
	cfg, _ := createDefaultConfig().(*Config)
	require.NoError(t, confmap.NewFromStringMap(map[string]any{
		"endpoint":                  "https://10.0.0.11:10250",
		"auth_type":                 "none",
		"ca_file":                   "/etc/kubelet/ca.crt",
		"insecure_skip_verify":      true,
		"timeout":                   "5s",
		"refresh_interval":          "30s",
		"wait_for_metadata":         true,
		"wait_for_metadata_timeout": "30s",
		"pod_delete_grace_period":   "0s",
	}).Unmarshal(cfg))
	require.NoError(t, cfg.Validate())
	assert.Equal(t, &Config{
		ClientConfig: kubelet.ClientConfig{
			Endpoint:           "https://10.0.0.11:10250",
			AuthType:           kubelet.AuthTypeNone,
			CAFile:             "/etc/kubelet/ca.crt",
			InsecureSkipVerify: true,
		},
		Timeout:                5 * time.Second,
		RefreshInterval:        30 * time.Second,
		WaitForMetadata:        true,
		WaitForMetadataTimeout: 30 * time.Second,
	}, cfg)
}

func TestFactory(t *testing.T) {
	factory := NewFactory()
	assert.Equal(t, typeStr, factory.Type().String())
	require.NoError(t, componenttest.CheckConfigStruct(factory.CreateDefaultConfig()))

	invalid, _ := factory.CreateDefaultConfig().(*Config)
	invalid.RefreshInterval = 0
	_, err := factory.CreateMetrics(context.Background(), processortest.NewNopSettings(factory.Type()), invalid, consumertest.NewNop())
	require.ErrorContains(t, err, "refresh_interval")

	k := newFakeKubelet(t, pods(t, []string{webPod, webUID, appContainer, digest}))
	next := new(consumertest.MetricsSink)
	p, err := factory.CreateMetrics(context.Background(), processortest.NewNopSettings(factory.Type()), testConfig(k), next)
	require.NoError(t, err)
	assert.True(t, p.Capabilities().MutatesData)
	require.NoError(t, p.Start(context.Background(), componenttest.NewNopHost()))
	require.NoError(t, p.ConsumeMetrics(context.Background(),
		metricsFor(resource{attrPodUID: webUID, attrContainerName: appContainer})))
	require.NoError(t, p.Shutdown(context.Background()))
	require.Len(t, next.AllMetrics(), 1)
	v, ok := next.AllMetrics()[0].ResourceMetrics().At(0).Resource().Attributes().Get(attrContainerImageID)
	require.True(t, ok)
	assert.Equal(t, digest, v.Str())
}
