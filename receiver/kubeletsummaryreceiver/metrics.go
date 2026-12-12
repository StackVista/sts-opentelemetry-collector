package kubeletsummaryreceiver

import (
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	statsv1alpha1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

const (
	scopeName = "github.com/stackvista/sts-opentelemetry-collector/receiver/kubeletsummaryreceiver"
	// Agent V2's common.KubeletMetricsPrefix.
	metricPrefix = "kubernetes."
)

// summaryMetrics produces the series of Agent V2's summary provider
// processSystemStats that kubeletstats does not.
func summaryMetrics(summary *statsv1alpha1.Summary, now time.Time) pmetric.Metrics {
	md := pmetric.NewMetrics()
	sm := pmetric.NewScopeMetrics()
	sm.Scope().SetName(scopeName)
	ts := pcommon.NewTimestampFromTime(now)

	if summary.Node.Runtime != nil {
		appendFsMetrics(sm.Metrics(), summary.Node.Runtime.ImageFs, "node.image.", ts)
	}

	if sm.Metrics().Len() > 0 {
		sm.MoveTo(md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty())
	}
	return md
}

// appendFsMetrics is Agent V2's reportFsMetric.
func appendFsMetrics(metrics pmetric.MetricSlice, fs *statsv1alpha1.FsStats, prefix string, ts pcommon.Timestamp) {
	if fs == nil || fs.UsedBytes == nil {
		return
	}
	appendGauge(metrics, prefix+"filesystem.usage", float64(*fs.UsedBytes), ts)
	if fs.CapacityBytes != nil && *fs.CapacityBytes != 0 {
		appendGauge(metrics, prefix+"filesystem.usage_pct", float64(*fs.UsedBytes)/float64(*fs.CapacityBytes), ts)
	}
}

func appendGauge(metrics pmetric.MetricSlice, name string, value float64, ts pcommon.Timestamp) {
	m := metrics.AppendEmpty()
	m.SetName(metricPrefix + name)
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(ts)
	dp.SetDoubleValue(value)
}
