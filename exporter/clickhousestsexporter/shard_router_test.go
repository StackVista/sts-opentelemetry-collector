package clickhousestsexporter

import (
	"context"
	"errors"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

func TestTraceShardPlacement(t *testing.T) {
	r := &shardRouter[logRow]{}
	// Golden values from ClickHouse jumpConsistentHash(xxHash64(TraceId), 3).
	for i := range 3 {
		require.Equal(t, i, r.shardFor(pcommon.TraceID{byte(i + 1)}, 3))
	}
	for i := range 200 {
		id := pcommon.TraceID{0, byte(i), 0xff}
		before, after := r.shardFor(id, 5), r.shardFor(id, 6)
		require.True(t, after == before || after == 5)
		require.Equal(t, i%3, r.shardFor(pcommon.TraceID{}, 3))
	}
}

type trackedConn struct {
	spanTestConn
	closed bool
}

func (c *trackedConn) Close() error { c.closed = true; return nil }

func TestRefreshKeepsLastTopologyAndRetiresRemovedReplicas(t *testing.T) {
	old, keep, added := &trackedConn{}, &trackedConn{}, &trackedConn{}
	nodes := map[string]*trackedConn{"old": old, "keep": keep, "added": added}
	topology := [][]string{{"old", "keep"}}
	r := shardRouter[int]{
		discover: func(context.Context) ([][]string, error) { return topology, nil },
		open: func(addr string) (driver.Conn, error) {
			if c := nodes[addr]; c != nil {
				return c, nil
			}
			return nil, errors.New("cannot open replica")
		},
	}
	require.NoError(t, r.refresh(t.Context()))
	topology = nil
	require.Error(t, r.refresh(t.Context()))
	require.Equal(t, [][]string{{"old", "keep"}}, r.shards)
	topology = [][]string{{"keep"}, {"added", "bad"}}
	require.Error(t, r.refresh(t.Context()))
	require.True(t, added.closed)
	require.False(t, old.closed)
	require.Same(t, keep, r.conns["keep"])
	nodes["added"] = &trackedConn{}
	topology = [][]string{{"keep"}, {"added"}}
	require.NoError(t, r.refresh(t.Context()))
	require.True(t, old.closed)
	require.Equal(t, topology, r.shards)
	require.NoError(t, r.close())
	require.True(t, keep.closed)
	require.True(t, nodes["added"].closed)
}

func TestShardBatchFailsOverWithinShard(t *testing.T) {
	first, second, other := &trackedConn{}, &trackedConn{}, &trackedConn{}
	var attempted []driver.Conn
	r := shardRouter[pcommon.TraceID]{
		shards: [][]string{{"a", "b"}, {"c"}}, conns: map[string]driver.Conn{"a": first, "b": second, "c": other},
		traceID: func(id pcommon.TraceID) pcommon.TraceID { return id },
		write: func(_ context.Context, conn driver.Conn, rows []pcommon.TraceID) error {
			require.Len(t, rows, 2)
			attempted = append(attempted, conn)
			if len(attempted) == 1 {
				return errors.New("replica unavailable")
			}
			return nil
		},
	}
	failed, err := r.push(t.Context(), []pcommon.TraceID{{1}, {1}})
	require.NoError(t, err)
	require.Empty(t, failed)
	require.Len(t, attempted, 2)
	require.NotSame(t, attempted[0], attempted[1])
	for _, conn := range attempted {
		require.NotSame(t, other, conn)
	}
}

func TestShardedWritersRetryOnlyFailedRecords(t *testing.T) {
	cfg := &Config{Endpoint: "tcp://localhost:9000", ShardCluster: "test", LogsTableName: "otel_logs_v1", LogsResourcesTableName: "otel_logs_resources_v1", TraceStorageFormat: TraceStorageFormatTypedV1}
	logs, err := NewLogsExporter(componenttest.NewNopTelemetrySettings(), cfg)
	require.NoError(t, err)
	traces, err := NewTracesExporter(zap.NewNop(), cfg)
	require.NoError(t, err)
	// Keep the writers and replace their transport with recording connections.
	require.NoError(t, logs.conn.Close())
	require.NoError(t, traces.typed.conn.Close())
	metadata, healthy, unavailable := &trackedConn{}, &trackedConn{}, &trackedConn{}
	unavailable.failAt = "INSERT"
	logs.conn, traces.typed.conn = metadata, metadata
	conns := map[string]driver.Conn{"healthy": healthy, "failed": unavailable}
	shards := [][]string{{"healthy"}, {"failed"}}
	logs.router.shards, logs.router.conns = shards, conns
	traces.typed.router.shards, traces.typed.router.conns = shards, conns
	ld := testLogs(3)
	td := ptrace.NewTraces()
	res := td.ResourceSpans().AppendEmpty()
	res.Resource().Attributes().PutStr("service.name", "cart")
	res.SetSchemaUrl("resource.schema")
	scope := res.ScopeSpans().AppendEmpty()
	scope.Scope().SetName("scope")
	scope.SetSchemaUrl("scope.schema")
	for i, id := range []pcommon.TraceID{{1}, {2}, {2}} {
		ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(i).SetTraceID(id)
		span := scope.Spans().AppendEmpty()
		span.SetTraceID(id)
	}
	var logErr consumererror.Logs
	require.ErrorAs(t, logs.PushLogsData(t.Context(), ld), &logErr)
	var spanErr consumererror.Traces
	require.ErrorAs(t, traces.PushTraceData(t.Context(), td), &spanErr)
	require.Equal(t, 2, logErr.Data().LogRecordCount())
	require.Equal(t, 2, spanErr.Data().SpanCount())
	require.Equal(t, scope.SchemaUrl(), spanErr.Data().ResourceSpans().At(0).ScopeSpans().At(0).SchemaUrl())
	require.Equal(t, ld.ResourceLogs().At(0).SchemaUrl(), logErr.Data().ResourceLogs().At(0).SchemaUrl())
	require.Equal(t, 3, ld.LogRecordCount())
	require.Equal(t, 3, td.SpanCount())
	require.Len(t, metadata.batches, 2)
	require.Len(t, healthy.batches, 2)
	require.Len(t, unavailable.batches, 2)
	unavailable.failAt = ""
	require.NoError(t, logs.PushLogsData(t.Context(), logErr.Data()))
	require.NoError(t, traces.PushTraceData(t.Context(), spanErr.Data()))
	require.Len(t, healthy.batches, 2)
	require.Len(t, metadata.batches, 2)
	require.Len(t, unavailable.batches, 4)
	require.Len(t, unavailable.batches[2].rows, 2)
	require.Len(t, unavailable.batches[3].rows, 2)
}
