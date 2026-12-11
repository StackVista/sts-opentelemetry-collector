package k8simageidprocessor //nolint:testpackage // Validates unexported defaults.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/processor/processortest"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestDefaultConfig(t *testing.T) {
	cfg, ok := createDefaultConfig().(*Config)
	require.True(t, ok)
	assert.Equal(t, authTypeServiceAccount, cfg.AuthType)
	assert.Empty(t, cfg.NodeName)
	assert.False(t, cfg.WaitForMetadata)
	assert.Equal(t, 10*time.Second, cfg.WaitForMetadataTimeout)
	assert.Equal(t, 120*time.Second, cfg.PodDeleteGracePeriod)
	require.ErrorContains(t, cfg.Validate(), "node_name")
}

func TestConfigValidate(t *testing.T) {
	for name, mutate := range map[string]func(*Config){
		"unknown auth type":     func(c *Config) { c.AuthType = "tls" },
		"no node name":          func(c *Config) { c.NodeName = "" },
		"negative wait timeout": func(c *Config) { c.WaitForMetadataTimeout = -time.Second },
		"negative delete grace": func(c *Config) { c.PodDeleteGracePeriod = -time.Second },
	} {
		t.Run(name, func(t *testing.T) {
			cfg, _ := createDefaultConfig().(*Config)
			cfg.NodeName = testNode
			require.NoError(t, cfg.Validate())
			mutate(cfg)
			assert.Error(t, cfg.Validate())
		})
	}
}

func TestConfigUnmarshal(t *testing.T) {
	cfg, _ := createDefaultConfig().(*Config)
	require.NoError(t, confmap.NewFromStringMap(map[string]any{
		"auth_type":                 "kubeConfig",
		"node_name":                 testNode,
		"wait_for_metadata":         true,
		"wait_for_metadata_timeout": "30s",
		"pod_delete_grace_period":   "0s",
	}).Unmarshal(cfg))
	require.NoError(t, cfg.Validate())
	assert.Equal(t, &Config{
		AuthType:               authTypeKubeConfig,
		NodeName:               testNode,
		WaitForMetadata:        true,
		WaitForMetadataTimeout: 30 * time.Second,
	}, cfg)
}

func TestFactory(t *testing.T) {
	factory := NewFactory()
	assert.Equal(t, typeStr, factory.Type().String())
	require.NoError(t, componenttest.CheckConfigStruct(factory.CreateDefaultConfig()))

	_, err := factory.CreateMetrics(context.Background(), processortest.NewNopSettings(factory.Type()),
		factory.CreateDefaultConfig(), consumertest.NewNop())
	require.ErrorContains(t, err, "node_name")

	cfg, _ := factory.CreateDefaultConfig().(*Config)
	cfg.NodeName = testNode
	cfg.AuthType = authTypeNone
	p, err := factory.CreateMetrics(context.Background(), processortest.NewNopSettings(factory.Type()), cfg, consumertest.NewNop())
	require.NoError(t, err)
	assert.True(t, p.Capabilities().MutatesData)
	require.NoError(t, p.Shutdown(context.Background()))
}

func TestStartTimesOutWaitingForMetadata(t *testing.T) {
	cfg, _ := createDefaultConfig().(*Config)
	cfg.NodeName = testNode
	cfg.WaitForMetadata = true
	cfg.WaitForMetadataTimeout = 100 * time.Millisecond
	client := fake.NewClientset()
	client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("forbidden")
	})
	p := newImageIDProcessor(cfg, func(*Config) (kubernetes.Interface, error) { return client, nil })
	t.Cleanup(func() { require.NoError(t, p.shutdown(context.Background())) })
	require.ErrorContains(t, p.start(context.Background(), componenttest.NewNopHost()), "timed out")
}
