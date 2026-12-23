//nolint:testpackage
package internal

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/metrics"
	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/types"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.uber.org/zap/zaptest"
)

func TestProjectionHash_DeterministicOverAttributeOrder(t *testing.T) {
	ref := types.NewExpressionRefSummary(
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{AttributeKeys: []string{"x", "y"}},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
	)
	refSummaries := newExpressionRefSummaryForSignal(settingsproto.METRICS, "m1", *ref)
	d := newDedup(t, 0.5, refSummaries)
	ctx1 := &ExpressionEvalContext{
		Resource: NewResource(
			map[string]any{
				"a": 1,
				"b": 2,
				"labels": map[string]any{
					"env":  "prod",
					"tier": []any{"frontend", "api"},
				},
			},
		),
		Datapoint: NewDatapoint(map[string]any{
			"x": 1, "y": 2,
		}),
	}
	ctx2 := &ExpressionEvalContext{
		Resource: NewResource(
			map[string]any{
				"b": 2, // swapped order of a and b
				"a": 1,
				"labels": map[string]any{
					"tier": []any{"frontend", "api"},
					"env":  "prod", // swapped map order
				},
			},
		),
		Datapoint: NewDatapoint(map[string]any{
			"y": 2, "x": 1, // swapped order
		}),
	}

	h1 := d.hasher.ProjectionHash("m1", settingsproto.METRICS, ctx1, ref)
	h2 := d.hasher.ProjectionHash("m1", settingsproto.METRICS, ctx2, ref)
	require.Equal(t, h1, h2, "Hash should be stable regardless of map iteration order")
}

func TestProjectionHash_SliceOrderMatters(t *testing.T) {
	ref := types.NewExpressionRefSummary(
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{AttributeKeys: []string{"roles"}},
	)
	refSummaries := newExpressionRefSummaryForSignal(settingsproto.METRICS, "m1", *ref)
	d := newDedup(t, 0.5, refSummaries)

	ctx1 := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{
			"roles": []any{"db", "cache"},
		}),
	}
	ctx2 := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{
			"roles": []any{"cache", "db"}, // reversed
		}),
	}

	h1 := d.hasher.ProjectionHash("m1", settingsproto.METRICS, ctx1, ref)
	h2 := d.hasher.ProjectionHash("m1", settingsproto.METRICS, ctx2, ref)

	require.NotEqual(t, h1, h2, "slice order must affect hash")
}

func TestProjectionHash_MappingIdentifierIsolation(t *testing.T) {
	refSummary1 := newExpressionRefSummaryForSignal(
		settingsproto.TRACES, "mapping-A", types.ExpressionRefSummary{})
	refSummary2 := newExpressionRefSummaryForSignal(
		settingsproto.TRACES, "mapping-B", types.ExpressionRefSummary{})
	d := newDedup(t, 0.5, mergeExpressionRefSummaries(refSummary1, refSummary2))

	ctx := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{"a": 1}),
	}

	h1 := d.hasher.ProjectionHash("mapping-A", settingsproto.TRACES, ctx, nil)
	h2 := d.hasher.ProjectionHash("mapping-B", settingsproto.TRACES, ctx, nil)

	require.NotEqual(t, h1, h2)
}

// {"a": nil} hashes differently from {}
func TestProjectionHash_NilVsMissing(t *testing.T) {
	ref := types.NewExpressionRefSummary(
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{AttributeKeys: []string{"a"}},
	)
	refSummaries := newExpressionRefSummaryForSignal(settingsproto.METRICS, "m1", *ref)
	d := newDedup(t, 0.5, refSummaries)

	ctx1 := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{"a": nil}),
	}
	ctx2 := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{}),
	}

	h1 := d.hasher.ProjectionHash("m1", settingsproto.METRICS, ctx1, ref)
	h2 := d.hasher.ProjectionHash("m1", settingsproto.METRICS, ctx2, nil)

	require.NotEqual(t, h1, h2)
}

func TestShouldSend_ContentChangesWhenReferencedInputChanges(t *testing.T) {
	ref := types.NewExpressionRefSummary(
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{AttributeKeys: []string{"kind"}},
		types.EntityRefSummary{AttributeKeys: []string{"unit"}},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
	)
	refSummaries := newExpressionRefSummaryForSignal(settingsproto.METRICS, "m1", *ref)
	d := newDedup(t, 0.25, refSummaries)
	ctx := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{"service.name": "cart"}),
		Metric:   NewMetric("m1", "desc", "unit"),
		Datapoint: NewDatapoint(map[string]any{
			"kind": "db",
		}),
	}

	send1 := d.ShouldSend("m1", settingsproto.METRICS, "element", ctx, time.Minute)
	require.True(t, send1)

	// Second call with same inputs -> should not Send (refresh window not reached)
	send2 := d.ShouldSend("m1", settingsproto.METRICS, "element", ctx, time.Minute)
	require.False(t, send2)

	// A referenced input change must be sent.
	ctx.Datapoint = NewDatapoint(map[string]any{"kind": "messaging"})
	send3 := d.ShouldSend("m1", settingsproto.METRICS, "element", ctx, time.Minute)
	require.True(t, send3)
}

func TestShouldSend_ChangeToAnInputReadWholeIsSent(t *testing.T) {
	ref := types.NewExpressionRefSummary(
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{All: true},
	)
	refSummaries := newExpressionRefSummaryForSignal(settingsproto.METRICS, "m1", *ref)
	d := newDedup(t, 0.25, refSummaries)
	ctx := &ExpressionEvalContext{Resource: NewResource(map[string]any{"port": "80"})}

	require.True(t, d.ShouldSend("m1", settingsproto.METRICS, "element", ctx, time.Minute))
	require.False(t, d.ShouldSend("m1", settingsproto.METRICS, "element", ctx, time.Minute))

	ctx.Resource = NewResource(map[string]any{"port": "81"})
	require.True(t, d.ShouldSend("m1", settingsproto.METRICS, "element", ctx, time.Minute))
}

func TestShouldSend_UnreferencedInputDoesNotTriggerSend(t *testing.T) {
	ref := types.NewExpressionRefSummary(
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
	)
	refSummaries := newExpressionRefSummaryForSignal(settingsproto.METRICS, "m1", *ref)
	d := newDedup(t, 0.5, refSummaries)

	ctx := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{"service.name": "cart"}),
		Metric:   NewMetric("ignored", "ignored", "ignored"),
	}

	send1 := d.ShouldSend("m1", settingsproto.METRICS, "element", ctx, time.Minute)
	require.True(t, send1)

	send2 := d.ShouldSend("m1", settingsproto.METRICS, "element", ctx, time.Minute)
	require.False(t, send2)

	// Change unreferenced var
	ctx.Metric.cachedMap["name"] = "changed"

	send3 := d.ShouldSend("m1", settingsproto.METRICS, "element", ctx, time.Minute)
	require.False(t, send3, "unreferenced input must not trigger send")
}

func TestShouldSend_RefreshAfterThreshold(t *testing.T) {
	// Set refreshFraction small to trigger quickly
	ttl := 200 * time.Millisecond
	refSummaries := newExpressionRefSummaryForSignal(settingsproto.TRACES, "m1", types.ExpressionRefSummary{})
	d := newDedup(t, 0.5, refSummaries)
	ctx := &ExpressionEvalContext{Resource: NewResource(map[string]any{"a": 1})}

	send1 := d.ShouldSend("m1", settingsproto.TRACES, "element", ctx, ttl)
	require.True(t, send1)

	// Immediately should not Send again
	send2 := d.ShouldSend("m1", settingsproto.TRACES, "element", ctx, ttl)
	require.False(t, send2)

	// Wait past refresh threshold (cacheTTL*refreshFraction)
	time.Sleep(ttl/2 + 20*time.Millisecond)

	send3 := d.ShouldSend("m1", settingsproto.TRACES, "element", ctx, ttl)
	require.True(t, send3)
}

func TestShouldSend_IdentityIsolationAndInvalidation(t *testing.T) {
	summary := types.ExpressionRefSummary{}
	d := newDedup(t, 0.5, map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary{
		settingsproto.LOGS:    {"mapping-a": &summary, "mapping-b": &summary},
		settingsproto.METRICS: {"mapping-a": &summary},
	})
	ctx := &ExpressionEvalContext{}
	require.True(t, d.ShouldSend("mapping-a", settingsproto.LOGS, "alpha", ctx, time.Minute))
	require.True(t, d.ShouldSend("mapping-a", settingsproto.LOGS, "beta", ctx, time.Minute))
	require.True(t, d.ShouldSend("mapping-b", settingsproto.LOGS, "alpha", ctx, time.Minute))
	require.True(t, d.ShouldSend("mapping-a", settingsproto.METRICS, "alpha", ctx, time.Minute))
	require.False(t, d.ShouldSend("mapping-a", settingsproto.METRICS, "alpha", ctx, time.Minute))

	d.Invalidate("mapping-a", "alpha")
	require.False(t, d.ShouldSend("mapping-a", settingsproto.LOGS, "beta", ctx, time.Minute))
	require.False(t, d.ShouldSend("mapping-b", settingsproto.LOGS, "alpha", ctx, time.Minute))
	require.True(t, d.ShouldSend("mapping-a", settingsproto.METRICS, "alpha", ctx, time.Minute),
		"deletion must invalidate the element regardless of its previous signal")
}

func TestShouldSend_ConcurrentDuplicates(t *testing.T) {
	d := newDedup(t, 0.5, newExpressionRefSummaryForSignal(settingsproto.LOGS, "mapping", types.ExpressionRefSummary{}))
	ctx := &ExpressionEvalContext{}
	var sends atomic.Int32
	var workers sync.WaitGroup
	for range 32 {
		workers.Go(func() {
			if d.ShouldSend("mapping", settingsproto.LOGS, "alpha", ctx, time.Minute) {
				sends.Add(1)
			}
		})
	}
	workers.Wait()
	require.EqualValues(t, 1, sends.Load())
}

func TestProjectionHash_DifferentLogBodiesProduceDifferentHashes(t *testing.T) {
	ref := types.NewExpressionRefSummary(
		types.EntityRefSummary{},
		types.EntityRefSummary{FieldKeys: []string{"body"}}, // Log refs body
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
	)
	refSummaries := newExpressionRefSummaryForSignal(settingsproto.LOGS, "m1", *ref)
	d := newDedup(t, 0.5, refSummaries)

	ctx1 := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{"k8s.cluster.name": "test"}),
		Log:      NewLog("event1", map[string]any{"kind": "WorkloadPolicy", "metadata": map[string]any{"name": "policy-a"}}, nil),
	}
	ctx2 := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{"k8s.cluster.name": "test"}),
		Log:      NewLog("event2", map[string]any{"kind": "WorkloadPolicy", "metadata": map[string]any{"name": "policy-b"}}, nil),
	}

	h1 := d.hasher.ProjectionHash("m1", settingsproto.LOGS, ctx1, ref)
	h2 := d.hasher.ProjectionHash("m1", settingsproto.LOGS, ctx2, ref)
	require.NotEqual(t, h1, h2, "different log bodies must produce different hashes")
}

func TestShouldSend_DifferentLogRecordsNotDeduplicated(t *testing.T) {
	ref := types.NewExpressionRefSummary(
		types.EntityRefSummary{},
		types.EntityRefSummary{FieldKeys: []string{"body"}},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
	)
	refSummaries := newExpressionRefSummaryForSignal(settingsproto.LOGS, "m1", *ref)
	d := newDedup(t, 0.5, refSummaries)

	ctx1 := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{"k8s.cluster.name": "test"}),
		Log:      NewLog("event1", map[string]any{"kind": "WorkloadPolicy", "metadata": map[string]any{"name": "policy-a"}}, nil),
	}
	ctx2 := &ExpressionEvalContext{
		Resource: NewResource(map[string]any{"k8s.cluster.name": "test"}),
		Log:      NewLog("event2", map[string]any{"kind": "WorkloadPolicy", "metadata": map[string]any{"name": "policy-b"}}, nil),
	}

	send1 := d.ShouldSend("m1", settingsproto.LOGS, "element", ctx1, time.Minute)
	require.True(t, send1, "first log record should be sent")

	send2 := d.ShouldSend("m1", settingsproto.LOGS, "element", ctx2, time.Minute)
	require.True(t, send2, "second log record with different body should also be sent")
}

func testCacheSettings() metrics.MeteredCacheSettings {
	return metrics.MeteredCacheSettings{
		Size:              100,
		EnableMetrics:     false,
		TTL:               time.Minute,
		TelemetrySettings: componenttest.NewNopTelemetrySettings(),
	}
}

func newExpressionRefSummaryForSignal(
	signal settingsproto.OtelInputSignal, mappingIdentifier string, summary types.ExpressionRefSummary,
) map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary {
	return map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary{
		signal: {
			mappingIdentifier: &summary,
		},
	}
}

func mergeExpressionRefSummaries(
	summaries map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary,
	rest ...map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary,
) map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary {
	result := make(map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary)
	for k, v := range summaries {
		result[k] = v
	}
	for _, summary := range rest {
		for k, v := range summary {
			result[k] = v
		}
	}
	return result
}

func newDedup(
	t *testing.T,
	refresh float64,
	expressionRefSummaries map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary,
) *TopologyDeduplicator {
	t.Helper()
	return NewTopologyDeduplicator(
		context.Background(),
		zaptest.NewLogger(t),
		DeduplicationConfig{
			Enabled:         true,
			RefreshFraction: refresh,
			CacheConfig:     testCacheSettings(),
		},
		&MockExpressionRefReader{expressionRefSummaries},
	)
}

type MockExpressionRefReader struct {
	// signal -> mappingIdentifier -> summary
	expressionRefSummaries map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary
}

func (m *MockExpressionRefReader) Current(
	signal settingsproto.OtelInputSignal, mappingIdentifier string,
) *types.ExpressionRefSummary {
	return m.expressionRefSummaries[signal][mappingIdentifier]
}

func TestProjectionHash_DelimitersInValuesDoNotCollide(t *testing.T) {
	ref := types.NewExpressionRefSummary(
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{AllAttributes: true},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
		types.EntityRefSummary{},
	)
	hasher := &SignalMappingProjectionHasher{}
	hash := func(attrs map[string]any) string {
		return hasher.ProjectionHash("m1", settingsproto.METRICS, &ExpressionEvalContext{Datapoint: NewDatapoint(attrs)}, ref)
	}

	require.NotEqual(t,
		hash(map[string]any{"a": "x;KbVSy"}),
		hash(map[string]any{"a": "x", "b": "y"}),
		"a string value containing delimiter bytes must not look like extra entries")
	require.NotEqual(t,
		hash(map[string]any{"a": map[string]any{}}),
		hash(map[string]any{"a": []any{}}),
		"an empty map and an empty list must hash differently")
}
