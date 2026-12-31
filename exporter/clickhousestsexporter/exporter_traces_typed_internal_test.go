package clickhousestsexporter

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stackvista/sts-opentelemetry-collector/exporter/clickhousestsexporter/logfields"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

const (
	typedTestResourcesTable = "otel_resources_v1"
	typedTestSpansTable     = "otel_traces_v1"
)

func typedTestTraces() ptrace.Traces {
	td := ptrace.NewTraces()
	resource := td.ResourceSpans().AppendEmpty()
	resource.Resource().Attributes().PutStr("service.name", "cart")
	resource.Resource().Attributes().PutStr("k8s.cluster.name", "cluster")
	resource.Resource().Attributes().PutStr("k8s.namespace.name", "namespace")
	resource.Resource().Attributes().PutInt("workers", math.MaxInt64)
	scope := resource.ScopeSpans().AppendEmpty()
	scope.Scope().SetName("instrumentation")
	scope.Scope().SetVersion("1.2.3")
	scope.Scope().Attributes().PutBool("scope-flag", false)
	span := scope.Spans().AppendEmpty()
	span.SetName("request")
	span.SetTraceID(pcommon.TraceID{0x12, 0x34})
	span.SetSpanID(pcommon.SpanID{0x56, 0x78})
	span.SetParentSpanID(pcommon.SpanID{0x90})
	span.SetKind(ptrace.SpanKindServer)
	span.SetStartTimestamp(1793707200123456789)
	span.SetEndTimestamp(1793707200133456790)
	span.TraceState().FromRaw("vendor=state")
	span.Status().SetCode(ptrace.StatusCodeError)
	span.Status().SetMessage("failed")
	attrs := span.Attributes()
	attrs.PutStr("text", "")
	attrs.PutInt("minimum", math.MinInt64)
	attrs.PutDouble("ratio", math.Copysign(0, -1))
	attrs.PutDouble("nan", math.NaN())
	attrs.PutDouble("infinity", math.Inf(1))
	attrs.PutBool("flag", false)
	attrs.PutEmpty("empty")
	attrs.PutEmptyBytes("bytes").FromRaw([]byte{0, 255, 128})
	attrs.PutEmptySlice("array").AppendEmpty().SetInt(math.MaxInt64)
	attrs.PutEmptyMap("object").PutStr("nested", "value")
	event := span.Events().AppendEmpty()
	event.SetName("exception")
	event.SetTimestamp(1793707200123456790)
	event.Attributes().PutInt("event-int", math.MaxInt64)
	event.Attributes().PutEmptyBytes("event-bytes")
	link := span.Links().AppendEmpty()
	link.SetTraceID(pcommon.TraceID{0xab})
	link.SetSpanID(pcommon.SpanID{0xcd})
	link.TraceState().FromRaw("link=state")
	link.Attributes().PutEmptyMap("link-map").PutBool("flag", true)
	return td
}

func TestTypedSpanRowsPreserveEnvelopeAndTypes(t *testing.T) {
	input := typedTestTraces()
	original := ptrace.NewTraces()
	input.CopyTo(original)
	result := typedSpanRows(input)
	require.NoError(t, result.err)
	require.Len(t, result.rows, 1)
	require.Len(t, result.resources, 1)
	require.Zero(t, result.rejected.SpanCount())
	row := result.rows[0]
	require.Equal(t, "request", row.span.Name())
	require.Equal(t, "cart", row.resource.serviceName)
	require.Equal(t, "instrumentation", row.scope.Name())
	require.Equal(t, "1.2.3", row.scope.Version())
	require.Equal(t, map[string]bool{"scope-flag": false}, row.scopeAttributes.Bools)
	require.Equal(t, map[string]string{"text": ""}, row.attributes.Strings)
	require.Equal(t, map[string]int64{"minimum": math.MinInt64}, row.attributes.Ints)
	require.True(t, math.Signbit(row.attributes.Doubles["ratio"]))
	require.True(t, math.IsNaN(row.attributes.Doubles["nan"]))
	require.True(t, math.IsInf(row.attributes.Doubles["infinity"], 1))
	require.Equal(t, map[string]bool{"flag": false}, row.attributes.Bools)
	require.Equal(t, "{}", row.attributes.Other["empty"])
	require.JSONEq(t, `{"bytesValue":"AP+A"}`, row.attributes.Other["bytes"])
	require.JSONEq(t, `{"arrayValue":{"values":[{"intValue":"9223372036854775807"}]}}`, row.attributes.Other["array"])
	require.JSONEq(t, `{"kvlistValue":{"values":[{"key":"nested","value":{"stringValue":"value"}}]}}`, row.attributes.Other["object"])
	require.Equal(t, []string{"exception"}, row.events.names)
	require.Equal(t, time.Unix(0, 1793707200123456790).UTC(), row.events.times[0])
	require.Equal(t, "9223372036854775807", row.events.attributes[0]["event-int"])
	require.Equal(t, "", row.events.attributes[0]["event-bytes"])
	require.Equal(t, string([]byte{0xab, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}), row.links.traceIDs[0])
	require.Equal(t, string([]byte{0xcd, 0, 0, 0, 0, 0, 0, 0}), row.links.spanIDs[0])
	require.Equal(t, []string{"link=state"}, row.links.traceStates)
	require.JSONEq(t, `{"flag":true}`, row.links.attributes[0]["link-map"])
	require.Equal(t, []string{"k8s.cluster.name:cluster", "k8s.scope:cluster/namespace"}, row.resource.authScope)
	marshaler := ptrace.ProtoMarshaler{}
	before, err := marshaler.MarshalTraces(original)
	require.NoError(t, err)
	after, err := marshaler.MarshalTraces(input)
	require.NoError(t, err)
	require.Equal(t, before, after, "encoding must not mutate input")
}

func TestTypedSpanDetailsMatchLegacyAttributeText(t *testing.T) {
	td, err := (&ptrace.JSONUnmarshaler{}).UnmarshalTraces([]byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"attributes":[
		{"key":"exception.message","value":{"stringValue":"UNAVAILABLE"}},
		{"key":"message.id","value":{"intValue":"1"}},
		{"key":"flag","value":{"boolValue":false}},
		{"key":"minimum","value":{"intValue":"-9223372036854775808"}},
		{"key":"maximum","value":{"intValue":"9223372036854775807"}},
		{"key":"ratio","value":{"doubleValue":107.88}},
		{"key":"negative-zero","value":{"doubleValue":-0}},
		{"key":"infinity","value":{"doubleValue":"Infinity"}},
		{"key":"nan","value":{"doubleValue":"NaN"}},
		{"key":"empty","value":{}},
		{"key":"empty-text","value":{"stringValue":""}},
		{"key":"literal-json","value":{"stringValue":"{\"stringValue\":\"literal\"}"}},
		{"key":"bytes","value":{"bytesValue":"AQAC"}},
		{"key":"empty-bytes","value":{"bytesValue":""}},
		{"key":"array","value":{"arrayValue":{"values":[{"bytesValue":""},{},{"stringValue":""}]}}},
		{"key":"object","value":{"kvlistValue":{"values":[{"key":"payload","value":{"bytesValue":""}}]}}},
		{"key":"nested-duplicate","value":{"kvlistValue":{"values":[
			{"key":"payload","value":{"stringValue":"first"}},{"key":"payload","value":{"boolValue":false}}
		]}}},
		{"key":"nested-infinity","value":{"arrayValue":{"values":[{"doubleValue":"Infinity"}]}}}
	]}]}]}]}`))
	require.NoError(t, err)
	span := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	event := span.Events().AppendEmpty()
	event.SetName("exception")
	event.SetTimestamp(1797337641603954497)
	span.Attributes().CopyTo(event.Attributes())
	span.Events().AppendEmpty().SetName("empty")
	link := span.Links().AppendEmpty()
	link.SetTraceID(pcommon.TraceID{1})
	link.SetSpanID(pcommon.SpanID{2})
	span.Attributes().CopyTo(link.Attributes())
	span.Links().AppendEmpty()

	result := typedSpanRows(td)
	require.NoError(t, result.err)
	require.Len(t, result.rows, 1)
	row := result.rows[0]
	times, names, events := convertEvents(span.Events())
	_, _, linkStates, links := convertLinks(span.Links())
	require.Equal(t, times, row.events.times)
	require.Equal(t, names, row.events.names)
	require.Equal(t, events, row.events.attributes)
	require.Equal(t, links, row.links.attributes)
	require.Equal(t, linkStates, row.links.traceStates)
	for key, expected := range map[string]string{
		"exception.message": "UNAVAILABLE",
		"message.id":        "1",
		"flag":              "false",
		"ratio":             "107.88",
		"negative-zero":     "-0",
		"empty-bytes":       "",
		"literal-json":      `{"stringValue":"literal"}`,
		"array":             `[null,null,""]`,
		"object":            `{"payload":null}`,
		"nested-duplicate":  `{"payload":false}`,
		"nested-infinity":   "",
	} {
		require.Equal(t, expected, row.events.attributes[0][key], key)
		require.Equal(t, expected, row.links.attributes[0][key], key)
	}
}

func TestTypedSpanResourceIdentityAndService(t *testing.T) {
	td := typedTestTraces()
	resource := td.ResourceSpans().At(0).Resource()
	first, err := newSpanResourceModel(resource)
	require.NoError(t, err)
	require.NotEqual(t, logfields.ResourceRef(resource.Attributes(), first.attributes), first.ref)
	reordered := pcommon.NewResource()
	resource.CopyTo(reordered)
	reordered.Attributes().Remove("service.name")
	reordered.Attributes().PutStr("service.name", "cart")
	same, err := newSpanResourceModel(reordered)
	require.NoError(t, err)
	require.Equal(t, first.ref, same.ref)
	reordered.Attributes().PutStr("workers", "9223372036854775807")
	different, err := newSpanResourceModel(reordered)
	require.NoError(t, err)
	require.NotEqual(t, first.ref, different.ref, "integer and string resources retain distinct identities")
	reordered.Attributes().Remove("service.name")
	missing, err := newSpanResourceModel(reordered)
	require.NoError(t, err)
	require.Empty(t, missing.serviceName)
	require.NotContains(t, missing.attributes.Strings, "service.name", "trace resources retain original attributes")
	reordered.Attributes().PutStr("service.name", "unknown_service")
	explicit, err := newSpanResourceModel(reordered)
	require.NoError(t, err)
	require.NotEqual(t, missing.ref, explicit.ref)
	require.Equal(t, "unknown_service", explicit.serviceName)
}

func TestTypedSpanRowsDeduplicateResourcesAndClassifyMissingIDs(t *testing.T) {
	td := typedTestTraces()
	td.ResourceSpans().At(0).CopyTo(td.ResourceSpans().AppendEmpty())
	span := td.ResourceSpans().At(1).ScopeSpans().At(0).Spans().At(0)
	span.SetTraceID(pcommon.TraceID{})
	span.SetSpanID(pcommon.SpanID{})
	span.SetParentSpanID(pcommon.SpanID{})
	result := typedSpanRows(td)
	require.NoError(t, result.err)
	require.Len(t, result.resources, 1)
	require.Len(t, result.rows, 2)
	require.Equal(t, "SPAN_PARENT_TYPE_ROOT", getSpanParentType(result.rows[1].span))
	span.SetParentSpanID(pcommon.SpanID{1})
	require.Equal(t, "SPAN_PARENT_TYPE_EXTERNAL", getSpanParentType(span))
	span.SetKind(ptrace.SpanKindInternal)
	require.Equal(t, SpanParentTypeInternal, getSpanParentType(span))
}

func TestTypedTraceStorageFormatValidation(t *testing.T) {
	for _, format := range []string{"", TraceStorageFormatLegacy, TraceStorageFormatTypedV1, "typo"} {
		t.Run(format, func(t *testing.T) {
			cfg := &Config{TraceStorageFormat: format}
			err := cfg.validateTraceStorageFormat()
			if format == "typo" {
				require.ErrorContains(t, err, "unknown trace_storage_format")
			} else {
				require.NoError(t, err)
			}
		})
	}
	for _, flags := range []struct{ traces, resources bool }{{true, false}, {false, true}, {true, true}} {
		cfg := &Config{TraceStorageFormat: TraceStorageFormatTypedV1, CreateTracesTable: flags.traces, CreateResourcesTable: flags.resources}
		exporter, err := NewTracesExporter(zap.NewNop(), cfg)
		require.Nil(t, exporter)
		require.ErrorContains(t, err, "managed by StackState")
	}
}

type spanTestConn struct {
	driver.Conn
	batches       []*spanTestBatch
	failAt        string
	failAppendAt  string
	failPrepareAt string
}

func (c *spanTestConn) PrepareBatch(_ context.Context, query string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	if c.failPrepareAt != "" && strings.Contains(query, c.failPrepareAt) {
		return nil, errors.New("prepare failed")
	}
	batch := &spanTestBatch{
		query: query, fail: strings.Contains(query, c.failAt) && c.failAt != "",
		failAppend: strings.Contains(query, c.failAppendAt) && c.failAppendAt != "",
	}
	c.batches = append(c.batches, batch)
	return batch, nil
}

type spanTestBatch struct {
	driver.Batch
	query      string
	rows       [][]any
	fail       bool
	failAppend bool
	sent       bool
	aborted    bool
}

func (b *spanTestBatch) Append(values ...any) error {
	if b.failAppend {
		return errors.New("append failed")
	}
	b.rows = append(b.rows, values)
	return nil
}

func (b *spanTestBatch) Abort() error {
	b.aborted = true
	return nil
}

func (b *spanTestBatch) Send() error {
	if b.fail {
		return errors.New("write failed")
	}
	b.sent = true
	return nil
}

func testTypedTraceExporter(t *testing.T, conn *spanTestConn) *typedTracesExporter {
	t.Helper()
	cache, err := lru.New[uuid.UUID, spanResourceVersion](100)
	require.NoError(t, err)
	return &typedTracesExporter{resourceInsertSQL: fmt.Sprintf(insertTypedSpanResourcesSQL, "otel_resources_v1"), conn: conn, writtenResources: cache}
}

func TestTypedTraceWritePublishesMetadataFirstAndRefreshes(t *testing.T) {
	conn := &spanTestConn{}
	e := testTypedTraceExporter(t, conn)
	td := typedTestTraces()
	require.NoError(t, e.push(context.Background(), td))
	require.Len(t, conn.batches, 2)
	require.Equal(t, fmt.Sprintf(insertTypedSpanResourcesSQL, "otel_resources_v1"), conn.batches[0].query)
	require.True(t, conn.batches[0].sent)
	require.Equal(t, insertTypedSpansSQL, conn.batches[1].query)
	values := conn.batches[1].rows[0]
	require.Len(t, values, 33)
	require.Equal(t, string([]byte{0x12, 0x34, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}), values[2])
	require.Equal(t, string([]byte{0x56, 0x78, 0, 0, 0, 0, 0, 0}), values[3])
	require.Equal(t, int64(10000001), values[21])
	require.NoError(t, e.push(context.Background(), td))
	require.Len(t, conn.batches, 3, "fresh resources need no duplicate publication")
	key := e.writtenResources.Keys()[0]
	version, _ := e.writtenResources.Get(key)
	version.writtenAt = time.Now().Add(-logsResourceRefreshInterval)
	e.writtenResources.Add(key, version)
	require.NoError(t, e.push(context.Background(), td))
	require.Len(t, conn.batches, 5, "expired resources refresh before new spans")
}

func TestTypedTraceWriteFailuresRetainRetryableState(t *testing.T) {
	for _, failed := range []string{typedTestResourcesTable, typedTestSpansTable} {
		t.Run(failed, func(t *testing.T) {
			conn := &spanTestConn{failAt: failed}
			e := testTypedTraceExporter(t, conn)
			td := typedTestTraces()
			err := e.push(context.Background(), td)
			require.ErrorContains(t, err, "write failed")
			require.False(t, consumererror.IsPermanent(err))
			if failed == typedTestResourcesTable {
				require.Len(t, conn.batches, 1, "failed metadata must prevent fact publication")
				require.Zero(t, e.writtenResources.Len(), "failed resources must not be cached")
			} else {
				require.Len(t, conn.batches, 2)
				require.Equal(t, 1, e.writtenResources.Len(), "acknowledged metadata may survive a fact failure")
			}
			conn.failAt = ""
			require.NoError(t, e.push(context.Background(), td))
			require.True(t, conn.batches[len(conn.batches)-1].sent)
		})
	}
}

func TestTypedTraceRowsRejectOnlyInvalidScopesOrSpans(t *testing.T) {
	td, err := (&ptrace.JSONUnmarshaler{}).UnmarshalTraces([]byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[
		{"name":"bad","attributes":[{"key":"x","value":{"stringValue":"first"}},{"key":"x","value":{"stringValue":"second"}}]},
		{"name":"good"}
	]}]}]}`))
	require.NoError(t, err)
	bad := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	bad.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(72 * time.Hour)))
	conn := &spanTestConn{}
	e := testTypedTraceExporter(t, conn)
	err = e.push(context.Background(), td)
	require.True(t, consumererror.IsPermanent(err))
	var partial consumererror.Traces
	require.ErrorAs(t, err, &partial)
	require.Equal(t, 1, partial.Data().SpanCount())
	require.Equal(t, "bad", partial.Data().ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Name())
	require.Len(t, conn.batches, 2)
	timestamp, ok := conn.batches[0].rows[0][0].(time.Time)
	require.True(t, ok)
	require.True(t, timestamp.Before(bad.StartTimestamp().AsTime()), "a rejected span must not extend resource retention")
	require.Len(t, conn.batches[1].rows, 1)
	require.Equal(t, "good", conn.batches[1].rows[0][6])
}

func TestTypedTraceAppendAndPrepareFailuresAreRetryable(t *testing.T) {
	for _, table := range []string{typedTestResourcesTable, typedTestSpansTable} {
		for _, stage := range []string{"prepare", "append"} {
			t.Run(table+"/"+stage, func(t *testing.T) {
				conn := &spanTestConn{}
				if stage == "prepare" {
					conn.failPrepareAt = table
				} else {
					conn.failAppendAt = table
				}
				e := testTypedTraceExporter(t, conn)
				require.ErrorContains(t, e.push(context.Background(), typedTestTraces()), stage+" failed")
				if table == typedTestResourcesTable {
					require.Zero(t, e.writtenResources.Len())
				} else {
					require.Equal(t, 1, e.writtenResources.Len())
				}
				if stage == "append" {
					require.True(t, conn.batches[len(conn.batches)-1].aborted, "release a failed native batch")
				}
				conn.failPrepareAt, conn.failAppendAt = "", ""
				require.NoError(t, e.push(context.Background(), typedTestTraces()))
				require.True(t, conn.batches[len(conn.batches)-1].sent)
			})
		}
	}
}

func TestTypedTraceInvalidMetadataDoesNotDropValidSiblings(t *testing.T) {
	duplicate := `[{"key":"x","value":{"intValue":"1"}},{"key":"x","value":{"intValue":"2"}}]`
	for name, payload := range map[string]string{
		"resource": `{"resourceSpans":[
			{"resource":{"attributes":` + duplicate + `},"scopeSpans":[{"spans":[{"name":"bad"}]}]},
			{"scopeSpans":[{"spans":[{"name":"good"}]}]}
		]}`,
		"scope": `{"resourceSpans":[{"scopeSpans":[
			{"scope":{"attributes":` + duplicate + `},"spans":[{"name":"bad"}]},
			{"spans":[{"name":"good"}]}
		]}]}`,
		"event": `{"resourceSpans":[{"scopeSpans":[{"spans":[
			{"name":"bad","events":[{"attributes":` + duplicate + `}]},{"name":"good"}
		]}]}]}`,
		"link": `{"resourceSpans":[{"scopeSpans":[{"spans":[
			{"name":"bad","links":[{"attributes":` + duplicate + `}]},{"name":"good"}
		]}]}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			td, err := (&ptrace.JSONUnmarshaler{}).UnmarshalTraces([]byte(payload))
			require.NoError(t, err)
			conn := &spanTestConn{}
			e := testTypedTraceExporter(t, conn)
			err = e.push(context.Background(), td)
			require.True(t, consumererror.IsPermanent(err))
			var partial consumererror.Traces
			require.ErrorAs(t, err, &partial)
			require.Equal(t, 1, partial.Data().SpanCount())
			require.Equal(t, "bad", partial.Data().ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Name())
			require.Len(t, conn.batches, 2)
			require.Len(t, conn.batches[0].rows, 1, "publish only metadata referenced by valid facts")
			require.Len(t, conn.batches[1].rows, 1)
			require.Equal(t, "good", conn.batches[1].rows[0][6])
		})
	}
}

func TestTypedSpanCarriersPreserveLegacyFormattingInputs(t *testing.T) {
	// These goldens also live independently in the platform's compatibility tests.
	// The new writer keeps the AnyValue, rather than its lossy AsString result.
	td, err := (&ptrace.JSONUnmarshaler{}).UnmarshalTraces([]byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"attributes":[
		{"key":"bytes","value":{"bytesValue":"AQAC"}},
		{"key":"empty-bytes","value":{"bytesValue":""}},
		{"key":"empty-array-values","value":{"arrayValue":{"values":[{"bytesValue":""},{},{"stringValue":""}]}}},
		{"key":"duplicate","value":{"kvlistValue":{"values":[
			{"key":"payload","value":{"doubleValue":"NaN"}},{"key":"payload","value":{}}
		]}}},
		{"key":"nonfinite","value":{"arrayValue":{"values":[{"doubleValue":"Infinity"}]}}},
		{"key":"numbers","value":{"arrayValue":{"values":[{"doubleValue":-0},{"doubleValue":1e-7},{"doubleValue":1e20}]}}}
	]}]}]}]}`))
	require.NoError(t, err)
	attrs := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes()
	for key, expected := range map[string]string{
		"bytes":              "AQAC",
		"empty-bytes":        "",
		"empty-array-values": `[null,null,""]`,
		"duplicate":          `{"payload":null}`,
		"nonfinite":          "",
		"numbers":            `[-0,1e-7,100000000000000000000]`,
	} {
		t.Run(key, func(t *testing.T) {
			value, exists := attrs.Get(key)
			require.True(t, exists)
			require.Equal(t, expected, value.AsString())
			carrier, err := logfields.EncodeAnyValue(value)
			require.NoError(t, err)
			roundTrip, err := (&ptrace.JSONUnmarshaler{}).UnmarshalTraces([]byte(
				`{"resourceSpans":[{"scopeSpans":[{"spans":[{"attributes":[{"key":"value","value":` + carrier + `}]}]}]}]}`))
			require.NoError(t, err)
			restored, exists := roundTrip.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().Get("value")
			require.True(t, exists)
			require.Equal(t, expected, restored.AsString())
			if key == "duplicate" {
				require.Equal(t, 2, restored.Map().Len(), "carrier preserves both entries and their order")
			}
		})
	}
}
