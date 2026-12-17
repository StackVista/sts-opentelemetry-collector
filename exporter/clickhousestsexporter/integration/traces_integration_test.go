//go:build integration

package clickhousestsexporter_test

import (
	"context"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stackvista/sts-opentelemetry-collector/exporter/clickhousestsexporter"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

func localSpanSchema(t *testing.T) string {
	t.Helper()
	content, err := os.ReadFile("testdata/otel_spans_schema.sql")
	require.NoError(t, err)
	return string(content)
}

func startTypedTracesExporter(t *testing.T, ch *clickHouse) *clickhousestsexporter.TracesExporter {
	t.Helper()
	cfg := ch.exporterConfig(func(cfg *clickhousestsexporter.Config) {
		cfg.TraceStorageFormat = clickhousestsexporter.TraceStorageFormatTypedV1
		cfg.CreateTracesTable, cfg.CreateResourcesTable = false, false
	})
	exporter, err := clickhousestsexporter.NewTracesExporter(zap.NewNop(), cfg)
	require.NoError(t, err)
	require.NoError(t, exporter.Start(context.Background(), nil))
	t.Cleanup(func() { _ = exporter.Shutdown(context.Background()) })
	return exporter
}

func testTypedTraces() ptrace.Traces {
	td := ptrace.NewTraces()
	resource := td.ResourceSpans().AppendEmpty()
	resource.Resource().Attributes().PutStr("service.name", "cart")
	resource.Resource().Attributes().PutStr("k8s.cluster.name", "cluster")
	resource.Resource().Attributes().PutStr("k8s.namespace.name", "namespace")
	resource.Resource().Attributes().PutInt("resource-int", math.MaxInt64)
	resource.Resource().Attributes().PutEmptyBytes("resource-bytes").FromRaw([]byte{0, 255})
	scope := resource.ScopeSpans().AppendEmpty()
	scope.Scope().SetName("instrumentation")
	scope.Scope().SetVersion("1.2.3")
	scope.Scope().Attributes().PutInt("scope-int", math.MinInt64)
	scope.Scope().Attributes().PutEmptyMap("scope-map").PutBool("enabled", true)
	span := scope.Spans().AppendEmpty()
	span.SetTraceID(pcommon.TraceID{0x12, 0x34})
	span.SetSpanID(pcommon.SpanID{0x56, 0x78})
	span.SetParentSpanID(pcommon.SpanID{0x90})
	span.SetName("request")
	span.SetKind(ptrace.SpanKindServer)
	start := pcommon.NewTimestampFromTime(time.Now().Add(-time.Second))
	span.SetStartTimestamp(start)
	span.SetEndTimestamp(start + 10_000_001)
	span.TraceState().FromRaw("vendor=state")
	span.Status().SetCode(ptrace.StatusCodeError)
	span.Status().SetMessage("failure")
	span.Attributes().PutStr("text", "")
	span.Attributes().PutInt("minimum", math.MinInt64)
	span.Attributes().PutDouble("ratio", math.Copysign(0, -1))
	span.Attributes().PutDouble("nan", math.NaN())
	span.Attributes().PutDouble("infinity", math.Inf(-1))
	span.Attributes().PutBool("flag", false)
	span.Attributes().PutEmpty("empty")
	span.Attributes().PutEmptyBytes("bytes").FromRaw([]byte{0, 255, 128})
	span.Attributes().PutEmptyBytes("empty-bytes")
	array := span.Attributes().PutEmptySlice("array")
	array.AppendEmpty().SetInt(math.MaxInt64)
	array.AppendEmpty().SetEmptyBytes()
	array.AppendEmpty().SetEmptyMap().PutDouble("special", math.Inf(1))
	span.Attributes().PutEmptyMap("map").PutStr("x", "value")
	event := span.Events().AppendEmpty()
	event.SetTimestamp(start + 1)
	event.SetName("exception")
	event.Attributes().PutInt("event-int", math.MaxInt64)
	event.Attributes().PutEmptyBytes("event-bytes")
	link := span.Links().AppendEmpty()
	link.SetTraceID(pcommon.TraceID{0xab})
	link.SetSpanID(pcommon.SpanID{0xcd})
	link.TraceState().FromRaw("link=state")
	link.Attributes().PutEmptyMap("link-map").PutBool("enabled", false)
	// Missing IDs remain fixed-width zero bytes and classify as a root.
	missing := scope.Spans().AppendEmpty()
	missing.SetName("missing")
	missing.SetStartTimestamp(start + 1)
	missing.SetEndTimestamp(start + 2)
	return td
}

type typedSpanRow struct {
	timestamp                                         time.Time
	resourceRef                                       uuid.UUID
	traceID, spanID, parentID, traceState, name, kind string
	service, scopeName, scopeVersion                  string
	scopeStrings                                      map[string]string
	scopeInts                                         map[string]int64
	scopeDoubles                                      map[string]float64
	scopeBools                                        map[string]bool
	scopeOther                                        map[string]string
	strings                                           map[string]string
	ints                                              map[string]int64
	doubles                                           map[string]float64
	bools                                             map[string]bool
	other                                             map[string]string
	duration                                          int64
	status, message, parentType                       string
	eventTimes                                        []time.Time
	eventNames                                        []string
	eventAttrs                                        []map[string]string
	linkTraceIDs, linkSpanIDs, linkStates             []string
	linkAttrs                                         []map[string]string
	authScope                                         []string
}

func (ch *clickHouse) spans(t *testing.T) map[string]typedSpanRow {
	t.Helper()
	rows, err := ch.db.Query(fmt.Sprintf(`SELECT Timestamp, ResourceRef, TraceId, SpanId, ParentSpanId, TraceState, SpanName, SpanKind,
		ServiceName, ScopeName, ScopeVersion, ScopeStrings, ScopeInts, ScopeDoubles, ScopeBools, ScopeOther,
		Strings, Ints, Doubles, Bools, Other, Duration, StatusCode, StatusMessage, SpanParentType,
		Events.Timestamp, Events.Name, Events.Attributes, Links.TraceId, Links.SpanId, Links.TraceState, Links.Attributes, AuthScope
		FROM %s.otel_traces_v1`, ch.database))
	require.NoError(t, err)
	defer rows.Close()
	result := make(map[string]typedSpanRow)
	for rows.Next() {
		var r typedSpanRow
		require.NoError(t, rows.Scan(&r.timestamp, &r.resourceRef, &r.traceID, &r.spanID, &r.parentID, &r.traceState, &r.name, &r.kind,
			&r.service, &r.scopeName, &r.scopeVersion, &r.scopeStrings, &r.scopeInts, &r.scopeDoubles, &r.scopeBools, &r.scopeOther,
			&r.strings, &r.ints, &r.doubles, &r.bools, &r.other, &r.duration, &r.status, &r.message, &r.parentType,
			&r.eventTimes, &r.eventNames, &r.eventAttrs, &r.linkTraceIDs, &r.linkSpanIDs, &r.linkStates, &r.linkAttrs, &r.authScope))
		result[r.name] = r
	}
	require.NoError(t, rows.Err())
	return result
}

func TestTypedTracesExporterRoundTrip(t *testing.T) {
	ch := startClickHouse(t)
	ch.applyLogSchema(t, localSpanSchema(t))
	exporter := startTypedTracesExporter(t, ch)
	td := testTypedTraces()
	require.NoError(t, exporter.PushTraceData(context.Background(), td))
	spans := ch.spans(t)
	require.Len(t, spans, 2)
	row := spans["request"]
	original := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	require.Equal(t, original.StartTimestamp().AsTime(), row.timestamp.UTC())
	require.Equal(t, int64(10_000_001), row.duration)
	require.Equal(t, string([]byte{0x12, 0x34, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}), row.traceID)
	require.Equal(t, string([]byte{0x56, 0x78, 0, 0, 0, 0, 0, 0}), row.spanID)
	require.Equal(t, string([]byte{0x90, 0, 0, 0, 0, 0, 0, 0}), row.parentID)
	require.Equal(t, "vendor=state", row.traceState)
	require.Equal(t, "server", row.kind)
	require.Equal(t, "cart", row.service)
	require.Equal(t, "instrumentation", row.scopeName)
	require.Equal(t, "1.2.3", row.scopeVersion)
	require.Equal(t, map[string]int64{"scope-int": math.MinInt64}, row.scopeInts)
	require.JSONEq(t, `{"kvlistValue":{"values":[{"key":"enabled","value":{"boolValue":true}}]}}`, row.scopeOther["scope-map"])
	require.Equal(t, map[string]string{"text": ""}, row.strings)
	require.Equal(t, map[string]int64{"minimum": math.MinInt64}, row.ints)
	require.True(t, math.Signbit(row.doubles["ratio"]))
	require.True(t, math.IsNaN(row.doubles["nan"]))
	require.True(t, math.IsInf(row.doubles["infinity"], -1))
	require.Equal(t, map[string]bool{"flag": false}, row.bools)
	require.Equal(t, "{}", row.other["empty"])
	require.JSONEq(t, `{"bytesValue":"AP+A"}`, row.other["bytes"])
	require.JSONEq(t, `{"bytesValue":""}`, row.other["empty-bytes"])
	require.JSONEq(t, `{"arrayValue":{"values":[{"intValue":"9223372036854775807"},{"bytesValue":""},{"kvlistValue":{"values":[{"key":"special","value":{"doubleValue":"Infinity"}}]}}]}}`, row.other["array"])
	require.JSONEq(t, `{"kvlistValue":{"values":[{"key":"x","value":{"stringValue":"value"}}]}}`, row.other["map"])
	require.Equal(t, "error", row.status)
	require.Equal(t, "failure", row.message)
	require.Equal(t, "SPAN_PARENT_TYPE_EXTERNAL", row.parentType)
	require.Equal(t, []string{"exception"}, row.eventNames)
	require.Equal(t, original.Events().At(0).Timestamp().AsTime(), row.eventTimes[0].UTC())
	require.Equal(t, "9223372036854775807", row.eventAttrs[0]["event-int"])
	require.Equal(t, "", row.eventAttrs[0]["event-bytes"])
	require.Equal(t, string([]byte{0xab, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}), row.linkTraceIDs[0])
	require.Equal(t, string([]byte{0xcd, 0, 0, 0, 0, 0, 0, 0}), row.linkSpanIDs[0])
	require.Equal(t, []string{"link=state"}, row.linkStates)
	require.JSONEq(t, `{"enabled":false}`, row.linkAttrs[0]["link-map"])
	require.Equal(t, []string{"k8s.cluster.name:cluster", "k8s.scope:cluster/namespace"}, row.authScope)
	missing := spans["missing"]
	require.Equal(t, string(make([]byte, 16)), missing.traceID)
	require.Equal(t, string(make([]byte, 8)), missing.spanID)
	require.Equal(t, string(make([]byte, 8)), missing.parentID)
	require.Equal(t, "SPAN_PARENT_TYPE_ROOT", missing.parentType)
	require.Empty(t, missing.eventNames)
	require.Empty(t, missing.linkTraceIDs)
	require.Equal(t, uint64(1), ch.count(t, "SELECT count() FROM %s.otel_traces_trace_id_ts_v1"), "unset IDs must not enter the lookup")
	require.Equal(t, uint64(0), ch.count(t, "SELECT count() FROM system.tables WHERE database = '%s' AND name IN ('otel_traces','otel_resources')"))
	var resourceRef uuid.UUID
	var strings map[string]string
	var ints map[string]int64
	var other map[string]string
	var scope []string
	require.NoError(t, ch.db.QueryRow(`SELECT ResourceRef, Strings, Ints, Other, AuthScope FROM `+ch.database+`.otel_resources_v1`).
		Scan(&resourceRef, &strings, &ints, &other, &scope))
	require.Equal(t, row.resourceRef, resourceRef)
	require.Equal(t, "cart", strings["service.name"])
	require.Equal(t, int64(math.MaxInt64), ints["resource-int"])
	require.JSONEq(t, `{"bytesValue":"AP8="}`, other["resource-bytes"])
	require.Equal(t, row.authScope, scope)
	// Repeated successful batches use the resource refresh cache.
	require.NoError(t, exporter.PushTraceData(context.Background(), td))
	require.Equal(t, uint64(1), ch.count(t, "SELECT count() FROM %s.otel_resources_v1"))
	require.Equal(t, uint64(4), ch.count(t, "SELECT count() FROM %s.otel_traces_v1"))
}

func TestTypedTracesExporterKeepsResourcesForFutureSpans(t *testing.T) {
	ch := startClickHouse(t)
	ch.applyLogSchema(t, localSpanSchema(t))
	exporter := startTypedTracesExporter(t, ch)
	ctx := context.Background()
	future := time.Now().UTC().Add(72 * time.Hour)
	assertResourceTimestamp := func(t *testing.T, service string, expected time.Time) {
		t.Helper()
		var timestamp time.Time
		require.NoError(t, ch.db.QueryRow(
			"SELECT max(Timestamp) FROM "+ch.database+".otel_resources_v1 WHERE Strings['service.name'] = ?", service,
		).Scan(&timestamp))
		require.Equal(t, expected, timestamp.UTC())
	}

	t.Run("first write uses the newest span across resource groups", func(t *testing.T) {
		td := testTypedTraces()
		first := td.ResourceSpans().At(0)
		first.Resource().Attributes().PutStr("service.name", "checkout")
		first.CopyTo(td.ResourceSpans().AppendEmpty())
		span := td.ResourceSpans().At(1).ScopeSpans().At(0).Spans().At(0)
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(future))
		span.SetEndTimestamp(span.StartTimestamp() + 1)

		require.NoError(t, exporter.PushTraceData(ctx, td))
		assertResourceTimestamp(t, "checkout", future)
	})

	t.Run("cached write refreshes for a later span", func(t *testing.T) {
		td := testTypedTraces()
		require.NoError(t, exporter.PushTraceData(ctx, td))
		span := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(future))
		span.SetEndTimestamp(span.StartTimestamp() + 1)

		require.NoError(t, exporter.PushTraceData(ctx, td))
		assertResourceTimestamp(t, "cart", future)
	})
}

func TestTypedTracesExporterWriteFailureRecovery(t *testing.T) {
	for _, failedTable := range []string{"otel_resources_v1", "otel_traces_v1"} {
		t.Run(failedTable, func(t *testing.T) {
			ch := startClickHouse(t)
			ch.applyLogSchema(t, localSpanSchema(t))
			exporter := startTypedTracesExporter(t, ch)
			_, err := ch.db.Exec(fmt.Sprintf("RENAME TABLE %s.%s TO %s.unavailable", ch.database, failedTable, ch.database))
			require.NoError(t, err)
			require.Error(t, exporter.PushTraceData(context.Background(), testTypedTraces()))
			_, err = ch.db.Exec(fmt.Sprintf("RENAME TABLE %s.unavailable TO %s.%s", ch.database, ch.database, failedTable))
			require.NoError(t, err)
			expectedResources := uint64(0)
			if failedTable == "otel_traces_v1" {
				expectedResources = 1
			}
			require.Equal(t, expectedResources, ch.count(t, "SELECT count() FROM %s.otel_resources_v1"),
				"only acknowledged metadata may be reused after a fact failure")
			require.Equal(t, uint64(0), ch.count(t, "SELECT count() FROM %s.otel_traces_v1"),
				"failed metadata must prevent fact publication")
			require.NoError(t, exporter.PushTraceData(context.Background(), testTypedTraces()))
			require.Equal(t, uint64(1), ch.count(t, "SELECT count() FROM %s.otel_resources_v1"))
			require.Equal(t, uint64(2), ch.count(t, "SELECT count() FROM %s.otel_traces_v1"))
		})
	}
}

func TestTypedTracesExporterIntrinsicValues(t *testing.T) {
	ch := startClickHouse(t)
	ch.applyLogSchema(t, localSpanSchema(t))
	exporter := startTypedTracesExporter(t, ch)
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	spans := rs.ScopeSpans().AppendEmpty().Spans()
	now := pcommon.NewTimestampFromTime(time.Now())
	for kind, name := range map[ptrace.SpanKind]string{
		ptrace.SpanKindUnspecified: "unspecified", ptrace.SpanKindInternal: "internal",
		ptrace.SpanKindServer: "server", ptrace.SpanKindClient: "client",
		ptrace.SpanKindProducer: "producer", ptrace.SpanKindConsumer: "consumer",
	} {
		for status, statusName := range map[ptrace.StatusCode]string{
			ptrace.StatusCodeUnset: "unset", ptrace.StatusCodeOk: "ok", ptrace.StatusCodeError: "error",
		} {
			span := spans.AppendEmpty()
			span.SetName(name + "/" + statusName)
			span.SetKind(kind)
			span.Status().SetCode(status)
			span.SetStartTimestamp(now)
			span.SetEndTimestamp(now + 1)
			span.SetParentSpanID(pcommon.SpanID{1})
		}
	}
	require.NoError(t, exporter.PushTraceData(context.Background(), td))
	result := ch.spans(t)
	require.Len(t, result, 18)
	for name, row := range result {
		require.Equal(t, name, row.kind+"/"+row.status)
		expectedParent := "SPAN_PARENT_TYPE_INTERNAL"
		if row.kind == "server" || row.kind == "consumer" {
			expectedParent = "SPAN_PARENT_TYPE_EXTERNAL"
		}
		require.Equal(t, expectedParent, row.parentType)
		require.Empty(t, row.service)
	}
}
