package kubeletsummaryreceiver //nolint:testpackage // Drives the unexported summary metrics builder.

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	statsv1alpha1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

const (
	metricImageFsUsage    = "kubernetes.node.image.filesystem.usage"
	metricImageFsUsagePct = "kubernetes.node.image.filesystem.usage_pct"
	fixtureUsedBytes      = 9871360000
	fixtureCapacityBytes  = 52521566208
)

func testNow() time.Time { return time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC) }

func fixtureSummary(t *testing.T, path string) *statsv1alpha1.Summary {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var summary statsv1alpha1.Summary
	require.NoError(t, json.Unmarshal(raw, &summary))
	return &summary
}

// gauges checks the shape every series has and returns their values by name.
func gauges(t *testing.T, md pmetric.Metrics) map[string]float64 {
	t.Helper()
	got := map[string]float64{}
	if md.ResourceMetrics().Len() == 0 {
		return got
	}
	require.Equal(t, 1, md.ResourceMetrics().Len())
	rm := md.ResourceMetrics().At(0)
	assert.Zero(t, rm.Resource().Attributes().Len(), "host-level series carry no resource attributes")
	require.Equal(t, 1, rm.ScopeMetrics().Len())
	assert.Equal(t, scopeName, rm.ScopeMetrics().At(0).Scope().Name())
	metrics := rm.ScopeMetrics().At(0).Metrics()
	require.Positive(t, metrics.Len())
	for i := range metrics.Len() {
		m := metrics.At(i)
		require.Equal(t, pmetric.MetricTypeGauge, m.Type(), m.Name())
		assert.Empty(t, m.Unit(), m.Name())
		require.Equal(t, 1, m.Gauge().DataPoints().Len(), m.Name())
		dp := m.Gauge().DataPoints().At(0)
		assert.Zero(t, dp.Attributes().Len(), m.Name())
		assert.Equal(t, pcommon.NewTimestampFromTime(testNow()), dp.Timestamp(), m.Name())
		require.Equal(t, pmetric.NumberDataPointValueTypeDouble, dp.ValueType(), m.Name())
		got[m.Name()] = dp.DoubleValue()
	}
	return got
}

func TestFixturesMatchAgentV2(t *testing.T) {
	for name, tc := range map[string]struct {
		path string
		want map[string]float64
	}{
		"image filesystem": {"testdata/summary.json", map[string]float64{
			metricImageFsUsage:    fixtureUsedBytes,
			metricImageFsUsagePct: float64(fixtureUsedBytes) / float64(fixtureCapacityBytes),
		}},
		"no image filesystem": {"testdata/summary-without-imagefs.json", map[string]float64{}},
		"zero capacity": {"testdata/summary-zero-capacity.json", map[string]float64{
			metricImageFsUsage: fixtureUsedBytes,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, gauges(t, summaryMetrics(fixtureSummary(t, tc.path), testNow())))
		})
	}
}

func TestMissingFields(t *testing.T) {
	used, capacity := uint64(300), uint64(1200)
	for name, tc := range map[string]struct {
		node statsv1alpha1.NodeStats
		want map[string]float64
	}{
		"no runtime": {statsv1alpha1.NodeStats{}, map[string]float64{}},
		"no used bytes": {
			statsv1alpha1.NodeStats{Runtime: &statsv1alpha1.RuntimeStats{ImageFs: &statsv1alpha1.FsStats{CapacityBytes: &capacity}}},
			map[string]float64{},
		},
		"no capacity": {
			statsv1alpha1.NodeStats{Runtime: &statsv1alpha1.RuntimeStats{ImageFs: &statsv1alpha1.FsStats{UsedBytes: &used}}},
			map[string]float64{metricImageFsUsage: 300},
		},
		"both": {
			statsv1alpha1.NodeStats{Runtime: &statsv1alpha1.RuntimeStats{ImageFs: &statsv1alpha1.FsStats{UsedBytes: &used, CapacityBytes: &capacity}}},
			map[string]float64{metricImageFsUsage: 300, metricImageFsUsagePct: 0.25},
		},
	} {
		t.Run(name, func(t *testing.T) {
			md := summaryMetrics(&statsv1alpha1.Summary{Node: tc.node}, testNow())
			assert.Equal(t, tc.want, gauges(t, md))
		})
	}
}
