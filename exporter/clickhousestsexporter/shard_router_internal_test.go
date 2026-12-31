package clickhousestsexporter

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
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
	const (
		oldAddr   = "old"
		keepAddr  = "keep"
		addedAddr = "added"
	)
	old, keep, added := &trackedConn{}, &trackedConn{}, &trackedConn{}
	nodes := map[string]*trackedConn{oldAddr: old, keepAddr: keep, addedAddr: added}
	topology := [][]string{{oldAddr, keepAddr}}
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
	require.Equal(t, [][]string{{oldAddr, keepAddr}}, r.shards)
	topology = [][]string{{keepAddr}, {addedAddr, "bad"}}
	require.Error(t, r.refresh(t.Context()))
	require.True(t, added.closed)
	require.False(t, old.closed)
	require.Same(t, keep, r.conns[keepAddr])
	nodes[addedAddr] = &trackedConn{}
	topology = [][]string{{keepAddr}, {addedAddr}}
	require.NoError(t, r.refresh(t.Context()))
	require.True(t, old.closed)
	require.Equal(t, topology, r.shards)
	require.NoError(t, r.close())
	require.True(t, keep.closed)
	require.True(t, nodes[addedAddr].closed)
}

func TestShardBatchFailsOverWithinShard(t *testing.T) {
	first, second, other := &trackedConn{}, &trackedConn{}, &trackedConn{}
	var attempted []driver.Conn
	r := shardRouter[pcommon.TraceID]{
		shards: [][]string{{"a", "b"}, {"c"}}, conns: map[string]driver.Conn{"a": first, "b": second, "c": other},
		traceID: func(id *pcommon.TraceID) pcommon.TraceID { return *id },
		write: func(_ context.Context, conn driver.Conn, rows rowBatch[pcommon.TraceID]) error {
			require.Len(t, rows.indexes, 2)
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
	const insertPrefix = "INSERT"
	cfg := &Config{Endpoint: "tcp://localhost:9000", ShardCluster: "test", ResourceDatabase: "otel_global_v1", LogsTableName: "otel_logs_v1", LogsResourcesTableName: "otel_logs_resources_v1", TraceStorageFormat: TraceStorageFormatTypedV1}
	settings := componenttest.NewNopTelemetrySettings()
	core, warnings := observer.New(zap.WarnLevel)
	settings.Logger = zap.New(core)
	logs, err := NewLogsExporter(settings, cfg)
	require.NoError(t, err)
	traces, err := NewTracesExporter(settings.Logger, cfg)
	require.NoError(t, err)
	// Keep the writers and replace their transport with recording connections.
	require.NoError(t, logs.conn.Close())
	require.NoError(t, traces.typed.conn.Close())
	metadata, healthy, unavailable := &trackedConn{}, &trackedConn{}, &trackedConn{}
	unavailable.failAt = insertPrefix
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
	bad, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs([]byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{
		"timeUnixNano":"1","attributes":[{"key":"dup","value":{"intValue":"1"}},{"key":"dup","value":{"intValue":"2"}}]
	}]}]}]}`))
	require.NoError(t, err)
	invalid := bad.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	invalid.CopyTo(ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().AppendEmpty())
	invalid.Attributes().CopyTo(scope.Spans().AppendEmpty().Attributes())
	ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().AppendEmpty() // no timestamp

	metadata.failPrepareAt = insertPrefix
	var metadataLogs consumererror.Logs
	var metadataSpans consumererror.Traces
	require.ErrorAs(t, logs.PushLogsData(t.Context(), ld), &metadataLogs)
	require.ErrorAs(t, traces.PushTraceData(t.Context(), td), &metadataSpans)
	require.Equal(t, 3, metadataLogs.Data().LogRecordCount())
	require.Equal(t, 3, metadataSpans.Data().SpanCount())
	require.Empty(t, healthy.batches)
	require.Empty(t, unavailable.batches)
	metadata.failPrepareAt = ""
	var logErr consumererror.Logs
	require.ErrorAs(t, logs.PushLogsData(t.Context(), ld), &logErr)
	var spanErr consumererror.Traces
	require.ErrorAs(t, traces.PushTraceData(t.Context(), td), &spanErr)
	require.Equal(t, 2, logErr.Data().LogRecordCount())
	require.Equal(t, 2, spanErr.Data().SpanCount())
	require.Equal(t, scope.SchemaUrl(), spanErr.Data().ResourceSpans().At(0).ScopeSpans().At(0).SchemaUrl())
	require.Equal(t, ld.ResourceLogs().At(0).SchemaUrl(), logErr.Data().ResourceLogs().At(0).SchemaUrl())
	for i := range 2 {
		require.Equal(t, pcommon.TraceID{2}, logErr.Data().ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(i).TraceID())
		require.Equal(t, pcommon.TraceID{2}, spanErr.Data().ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(i).TraceID())
	}
	require.Equal(t, 5, ld.LogRecordCount())
	require.Equal(t, 4, td.SpanCount())
	require.Len(t, metadata.batches, 2)
	require.Len(t, healthy.batches, 2)
	require.Len(t, unavailable.batches, 2)
	for i, table := range []string{"otel_logs_resources_v1", "otel_resources_v1"} {
		require.Equal(t, "`otel_global_v1`."+table, strings.Fields(metadata.batches[i].query)[2])
	}
	for i, table := range []string{"otel_logs_v1", "otel_traces_v1"} {
		require.Equal(t, table, strings.Fields(healthy.batches[i].query)[2])
		require.Equal(t, table, strings.Fields(unavailable.batches[i].query)[2])
	}
	unavailable.failAt = ""
	require.NoError(t, logs.PushLogsData(t.Context(), logErr.Data()))
	require.NoError(t, traces.PushTraceData(t.Context(), spanErr.Data()))
	require.Len(t, healthy.batches, 2)
	require.Len(t, metadata.batches, 2)
	require.Len(t, unavailable.batches, 4)
	require.Len(t, unavailable.batches[2].rows, 2)
	require.Len(t, unavailable.batches[3].rows, 2)
	require.Equal(t, 4, warnings.Len())
	for _, entry := range warnings.All() {
		require.EqualValues(t, 1, entry.ContextMap()["records"])
		require.Contains(t, entry.ContextMap()["error"], "duplicate attribute key")
	}

	// Every accepted record failed: exporterhelper can reuse its original request.
	healthy.failPrepareAt, unavailable.failPrepareAt = insertPrefix, insertPrefix
	validLogs := metadataLogs.Data()
	err = logs.PushLogsData(t.Context(), validLogs)
	require.Error(t, err)
	require.NotErrorAs(t, err, &logErr)
	err = traces.PushTraceData(t.Context(), metadataSpans.Data())
	require.Error(t, err)
	require.NotErrorAs(t, err, &spanErr)

	validLogs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().AppendEmpty()
	require.ErrorAs(t, logs.PushLogsData(t.Context(), validLogs), &logErr)
	require.Equal(t, 3, logErr.Data().LogRecordCount())
}

func TestShardReplicaHandshakeTimeout(t *testing.T) {
	for _, tc := range []struct {
		name           string
		replicas       []string
		stalledAttempt int
		expectSuccess  bool
	}{
		{"first", []string{"a", "b"}, 1, true},
		{"last", []string{"a", "b"}, 2, false},
		{"only", []string{"a"}, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer func() { _ = listener.Close() }()
			// The TCP backlog accepts the connection; no server sends a ClickHouse hello.
			pool, err := clickhouse.Open(&clickhouse.Options{Addr: []string{listener.Addr().String()}, DialTimeout: 2 * time.Second, DialStrategy: dialReplica})
			require.NoError(t, err)
			defer func() { _ = pool.Close() }()
			end := time.Now().Add(300 * time.Millisecond)
			ctx, cancel := context.WithDeadline(t.Context(), end)
			defer cancel()
			calls := 0
			router := shardRouter[int]{shards: [][]string{tc.replicas}, write: func(attempt context.Context, _ driver.Conn, _ rowBatch[int]) error {
				calls++
				attemptEnd, _ := attempt.Deadline()
				require.Equal(t, end, attemptEnd)
				if calls == tc.stalledAttempt {
					return pool.Ping(attempt)
				}
				if calls < tc.stalledAttempt {
					return errors.New("replica unavailable")
				}
				return attempt.Err()
			}}
			_, err = router.push(ctx, []int{1})
			if tc.expectSuccess {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "handshake")
			}
			require.Equal(t, len(tc.replicas), calls)
			require.True(t, time.Now().Before(end.Add(50*time.Millisecond)), "handshake exceeded the export deadline")
		})
	}
}

func TestShardOutageReturnsOriginalRows(t *testing.T) {
	failure := errors.New("replica unavailable")
	r := shardRouter[pcommon.TraceID]{
		shards:  [][]string{{"a"}, {"b"}, {"unused"}},
		traceID: func(id *pcommon.TraceID) pcommon.TraceID { return *id },
		write:   func(context.Context, driver.Conn, rowBatch[pcommon.TraceID]) error { return failure },
	}
	rows := []pcommon.TraceID{{1}, {2}, {1}}
	failed, err := r.push(t.Context(), rows)
	require.ErrorIs(t, err, failure)
	require.Nil(t, failed.indexes)
	require.Same(t, &rows[0], &failed.rows[0])
}

func BenchmarkShardPartition(b *testing.B) {
	for _, count := range []int{1, 4} {
		b.Run(fmt.Sprintf("%d-shards", count), func(b *testing.B) {
			rows := make([]typedSpanRow, 40000)
			router := shardRouter[typedSpanRow]{
				shards:  make([][]string, count),
				traceID: func(*typedSpanRow) pcommon.TraceID { return pcommon.TraceID{} },
				write:   func(context.Context, driver.Conn, rowBatch[typedSpanRow]) error { return nil },
			}
			for i := range router.shards {
				router.shards[i] = []string{"test"}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := router.push(b.Context(), rows); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
