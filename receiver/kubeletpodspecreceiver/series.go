package kubeletpodspecreceiver

import (
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

const (
	scopeName  = "github.com/stackvista/sts-opentelemetry-collector/receiver/kubeletpodspecreceiver"
	attrReason = "reason"
)

// seriesBuilder keeps one gauge per resource, name and reason, the last one
// set, as the Agent V2 aggregator keeps one value per context.
type seriesBuilder struct {
	ts        pcommon.Timestamp
	byKey     map[string]*resourceSeries
	resources []*resourceSeries
}

type resourceSeries struct {
	attrs   attributes
	byName  map[string]*metricSeries
	metrics []*metricSeries
}

type metricSeries struct {
	name     string
	byReason map[string]int
	points   []point
}

type point struct {
	reason string
	value  float64
}

func newSeriesBuilder(now time.Time) *seriesBuilder {
	return &seriesBuilder{ts: pcommon.NewTimestampFromTime(now), byKey: map[string]*resourceSeries{}}
}

func (b *seriesBuilder) gauge(attrs attributes, name string, value float64, reason string) {
	key := attrs.identity()
	r, ok := b.byKey[key]
	if !ok {
		r = &resourceSeries{attrs: attrs, byName: map[string]*metricSeries{}}
		b.byKey[key] = r
		b.resources = append(b.resources, r)
	}
	m, ok := r.byName[name]
	if !ok {
		m = &metricSeries{name: name, byReason: map[string]int{}}
		r.byName[name] = m
		r.metrics = append(r.metrics, m)
	}
	if i, ok := m.byReason[reason]; ok {
		m.points[i].value = value
		return
	}
	m.byReason[reason] = len(m.points)
	m.points = append(m.points, point{reason, value})
}

func (b *seriesBuilder) metrics() pmetric.Metrics {
	md := pmetric.NewMetrics()
	for _, r := range b.resources {
		rm := md.ResourceMetrics().AppendEmpty()
		attrs := rm.Resource().Attributes()
		for _, kv := range r.attrs {
			if kv.key == attrImageRepoDigest {
				attrs.PutEmptySlice(kv.key).AppendEmpty().SetStr(kv.value)
				continue
			}
			attrs.PutStr(kv.key, kv.value)
		}
		sm := rm.ScopeMetrics().AppendEmpty()
		sm.Scope().SetName(scopeName)
		for _, m := range r.metrics {
			metric := sm.Metrics().AppendEmpty()
			metric.SetName(m.name)
			gauge := metric.SetEmptyGauge()
			for _, p := range m.points {
				dp := gauge.DataPoints().AppendEmpty()
				dp.SetTimestamp(b.ts)
				dp.SetDoubleValue(p.value)
				if p.reason != "" {
					dp.Attributes().PutStr(attrReason, p.reason)
				}
			}
		}
	}
	return md
}
