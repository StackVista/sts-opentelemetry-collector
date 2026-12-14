package filenrreceiver //nolint:testpackage // Validates unexported defaults.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestDefaultConfig(t *testing.T) {
	cfg, ok := createDefaultConfig().(*Config)
	require.True(t, ok)
	assert.Equal(t, 15*time.Second, cfg.CollectionInterval)
	assert.Empty(t, cfg.RootPath)
	require.NoError(t, cfg.Validate())
}

func TestConfigValidate(t *testing.T) {
	for name, mutate := range map[string]func(*Config){
		"zero interval":     func(c *Config) { c.CollectionInterval = 0 },
		"missing root path": func(c *Config) { c.RootPath = "/does/not/exist" },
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
		"collection_interval": "30s",
		"root_path":           "testdata/hostfs",
	}).Unmarshal(cfg))
	require.NoError(t, cfg.Validate())
	assert.Equal(t, 30*time.Second, cfg.CollectionInterval)
	assert.Equal(t, "testdata/hostfs", cfg.RootPath)
}

func TestFactory(t *testing.T) {
	factory := NewFactory()
	assert.Equal(t, typeStr, factory.Type().String())
	require.NoError(t, componenttest.CheckConfigStruct(factory.CreateDefaultConfig()))

	cfg, _ := factory.CreateDefaultConfig().(*Config)
	cfg.RootPath = "/does/not/exist"
	_, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(factory.Type()), cfg, consumertest.NewNop())
	assert.Error(t, err)
}

func TestReceiverSendsEachCollection(t *testing.T) {
	t.Setenv(hostProcEnv, "")
	factory := NewFactory()
	cfg, _ := factory.CreateDefaultConfig().(*Config)
	cfg.RootPath = "testdata/hostfs"
	cfg.CollectionInterval = 10 * time.Millisecond
	sink := new(consumertest.MetricsSink)
	rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(factory.Type()), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, rcv.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, rcv.Shutdown(context.Background())) })

	require.Eventually(t, func() bool { return len(sink.AllMetrics()) >= 2 }, 5*time.Second, 10*time.Millisecond)
	md := sink.AllMetrics()[1]
	assert.Equal(t, 5, md.DataPointCount())
	m := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(3)
	assert.Equal(t, metricUsed, m.Name())
	assert.InDelta(t, 695.0, m.Gauge().DataPoints().At(0).DoubleValue(), 0)
}
