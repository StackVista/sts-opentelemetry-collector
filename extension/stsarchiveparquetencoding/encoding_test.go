//nolint:goconst,testpackage // Check the physical schema and its decoded values together.
package stsarchiveparquetencoding

import (
	"bytes"
	"context"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/parquet-go/parquet-go"
	"github.com/stackvista/sts-opentelemetry-collector/exporter/clickhousestsexporter/logfields"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

func fixtureLogs(t *testing.T) plog.Logs {
	t.Helper()
	body, err := os.ReadFile("testdata/otlp.json")
	if err != nil {
		t.Fatal(err)
	}
	logs, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(body)
	if err != nil {
		t.Fatal(err)
	}
	return logs
}

func TestMarshalLogsPreservesTypedOTLP(t *testing.T) {
	factory := NewFactory()
	settings := extension.Settings{
		ID:                component.NewID(factory.Type()),
		TelemetrySettings: component.TelemetrySettings{MeterProvider: noop.NewMeterProvider()},
	}
	ext, err := factory.Create(t.Context(), settings, factory.CreateDefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	encoder, ok := ext.(plog.Marshaler)
	if !ok {
		t.Fatal("extension must implement plog.Marshaler")
	}
	input := fixtureLogs(t)
	original, err := (&plog.ProtoMarshaler{}).MarshalLogs(input)
	if err != nil {
		t.Fatal(err)
	}
	before := time.Now().UnixNano()
	data, err := encoder.MarshalLogs(input)
	after := time.Now().UnixNano()
	if err != nil {
		t.Fatal(err)
	}
	unchanged, err := (&plog.ProtoMarshaler{}).MarshalLogs(input)
	if err != nil || !bytes.Equal(original, unchanged) {
		t.Fatal("archive mutated shared fan-out input")
	}
	rows, err := parquet.Read[archiveRow](bytes.NewReader(data), int64(len(data)))
	if err != nil || len(rows) != 3 {
		t.Fatalf("read %d rows, err %v", len(rows), err)
	}
	for i, row := range rows {
		if row.IngestedAt < before || row.IngestedAt > after || row.IngestedAt != rows[0].IngestedAt || row.BatchID == "" || row.BatchID != rows[0].BatchID || row.PolicyVersion != policyVersion {
			t.Fatal("invalid encoding batch metadata")
		}
		if row.Ordinal != int64(i) || row.SchemaVersion != schemaVersion {
			t.Fatalf("bad occurrence: %+v", row)
		}
		if !reflect.DeepEqual(row.AuthScope, []string{"k8s.cluster.name:cluster", "k8s.scope:cluster/namespace"}) {
			t.Fatalf("bad authorization scope: %v", row.AuthScope)
		}
		for _, attrs := range []map[string]string{row.ResourceStrings, row.ScopeStrings, row.Strings} {
			for key := range attrs {
				if logfields.IsCredentialKey(key) {
					t.Fatal("persisted transport credential")
				}
			}
		}
		if i == 0 {
			if len(row.ResourceEntityRefs) != 1 {
				t.Fatal("lost resource entity reference")
			}
			ref := row.ResourceEntityRefs[0]
			if ref.Type != "k8s.namespace" || ref.SchemaURL != "https://example.org/entity-schema" ||
				len(ref.DescriptionKeys) != 0 || !reflect.DeepEqual(ref.IDKeys, []string{"k8s.cluster.name", "k8s.namespace.name"}) {
				t.Fatal("incorrect entity reference")
			}
			if row.EventName != "application.start" || row.SourceUnixNano != 1796039999123456789 || row.ObservedUnixNano != 1796039999123456790 ||
				row.ResourceSchemaURL != "https://example.org/resource-schema" || row.ScopeSchemaURL != "https://example.org/scope-schema" ||
				row.ScopeDroppedAttributesCount != 2 || row.DroppedAttributesCount != 3 || row.ResourceDroppedAttributesCount != 4 ||
				row.Flags != 257 || row.TraceFlags != 1 || row.OriginalSeverityNumber != 17 || row.SeverityNumber != 17 ||
				row.TraceID != [16]byte{1} || row.SpanID != [8]byte{2} {
				t.Fatal("lost envelope fields")
			}
			empty, present := row.Strings["empty_string"]
			if row.Ints["large"] != math.MaxInt64 || !math.IsNaN(row.Doubles["double"]) || !math.Signbit(row.Doubles["negative_zero"]) || !row.Bools["true"] ||
				!present || empty != "" || row.ResourceOther["resource.empty"] != "{}" ||
				row.ScopeOther["scope.array"] != `{"arrayValue":{"values":[{"intValue":"-7"},{"boolValue":true},{}]}}` {
				t.Fatal("lost typed attributes")
			}
			if row.BodyOther != `{"kvlistValue":{"values":[{"key":"bytes","value":{"bytesValue":"AQIA"}},{"key":"nested","value":{"kvlistValue":{"values":[{"key":"empty","value":{}}]}}}]}}` {
				t.Fatalf("incorrect sanitized body: %s", row.BodyOther)
			}
		}
		if i == 1 && (row.TimestampSource != "observed" || row.Timestamp != 42) {
			t.Fatal("observed timestamp fallback missing")
		}
		if i == 2 && (row.TimestampSource != "missing" || row.Timestamp != 0) {
			t.Fatal("missing clocks were replaced or discarded")
		}
	}
}

func TestFilteredOnlyBatch(t *testing.T) {
	logs := plog.NewLogs()
	scope := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	scope.Scope().SetName(observerScope)
	record := scope.LogRecords().AppendEmpty()
	record.SetEventName("KubernetesObjectEvent")
	record.Attributes().PutStr("event.domain", "k8s")
	record.Attributes().PutStr("k8s.resource.kind", "Pod")
	record.Attributes().PutStr("k8s.resource.group", "")
	for _, input := range []plog.Logs{logs, plog.NewLogs()} {
		data, err := (parquetEncoding{}).MarshalLogs(input)
		if err != nil || data != nil {
			t.Fatalf("empty selection returned %d bytes, err %v", len(data), err)
		}
	}
	scope.LogRecords().AppendEmpty().Body().SetStr("application message")
	data, err := (parquetEncoding{}).MarshalLogs(logs)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := parquet.Read[archiveRow](bytes.NewReader(data), int64(len(data)))
	if err != nil || len(rows) != 1 || rows[0].Body != "application message" || rows[0].Ordinal != 0 {
		t.Fatalf("unexpected mixed batch: %+v, %v", rows, err)
	}
}

func TestTopologySelectionPreservesApplicationLogsAndKubernetesEvents(t *testing.T) {
	for _, tc := range []struct {
		scope, domain, event, kind, group string
		boundary, exclude                 bool
	}{
		{"application", "k8s", "StackState Topology", "Pod", "", false, false},
		{"application", "k8s", "KubernetesObjectEvent", "Pod", "", false, false},
		{observerScope, "", "KubernetesObjectEvent", "Pod", "", false, false},
		{observerScope, "k8s", "KubernetesObjectEvent", "Event", "", false, false},
		{observerScope, "k8s", "KubernetesObjectEvent", "Event", "events.k8s.io", false, false},
		{observerScope, "k8s", "KubernetesCustomResourceEvent", "Event", "example.org", false, true},
		{observerScope, "k8s", "KubernetesCustomResourceDefinitionEvent", "Example", "example.org", false, true},
		{observerScope, "k8s", "KubernetesSnapshotBoundary", "", "", true, true},
	} {
		record := plog.NewLogRecord()
		record.SetEventName(tc.event)
		record.Attributes().PutStr("event.domain", tc.domain)
		record.Attributes().PutStr("k8s.resource.kind", tc.kind)
		record.Attributes().PutStr("k8s.resource.group", tc.group)
		if tc.boundary {
			record.Attributes().PutStr("k8s.snapshot.boundary", "end")
		}
		if isObserverTopology(tc.scope, record) != tc.exclude {
			t.Fatalf("wrong archive selection for %+v", tc)
		}
	}
}

func TestRowsKeepTheirOwnResourceAndScope(t *testing.T) {
	logs := plog.NewLogs()
	for _, cluster := range []string{"east", "west"} {
		resource := logs.ResourceLogs().AppendEmpty()
		resource.Resource().Attributes().PutStr("k8s.cluster.name", cluster)
		for _, scopeName := range []string{"api", "audit"} {
			scope := resource.ScopeLogs().AppendEmpty()
			scope.Scope().SetName(scopeName)
			scope.Scope().Attributes().PutStr("name", scopeName)
			scope.LogRecords().AppendEmpty().Body().SetStr(cluster + "/" + scopeName)
		}
	}
	body, err := (parquetEncoding{}).MarshalLogs(logs)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := parquet.Read[archiveRow](bytes.NewReader(body), int64(len(body)))
	if err != nil || len(rows) != 4 {
		t.Fatalf("read %d rows, err %v", len(rows), err)
	}
	for i, row := range rows {
		cluster := row.ResourceStrings["k8s.cluster.name"]
		if row.Ordinal != int64(i) || row.Body != cluster+"/"+row.ScopeName || row.ScopeStrings["name"] != row.ScopeName || !reflect.DeepEqual(row.AuthScope, []string{"k8s.cluster.name:" + cluster}) {
			t.Fatalf("context mismatch for %s: resource %q, scope %q, auth %v", row.Body, cluster, row.ScopeName, row.AuthScope)
		}
	}
	if rows[0].ResourceRef != rows[1].ResourceRef || rows[0].ResourceRef == rows[2].ResourceRef {
		t.Fatal("resource identity crossed group boundaries")
	}
}

func TestChunkedArchive(t *testing.T) {
	logs := plog.NewLogs()
	for group, count := range []int{archiveChunkSize - 1, archiveChunkSize + 2} {
		resource := logs.ResourceLogs().AppendEmpty()
		resource.Resource().Attributes().PutInt("group", int64(group))
		scope := resource.ScopeLogs().AppendEmpty()
		scope.Scope().SetName(observerScope)
		for i := range count {
			record := scope.LogRecords().AppendEmpty()
			record.Attributes().PutInt("index", int64(i))
		}
		boundary := scope.LogRecords().AppendEmpty()
		boundary.SetEventName("KubernetesSnapshotBoundary")
		boundary.Attributes().PutStr("event.domain", "k8s")
		boundary.Attributes().PutStr("k8s.snapshot.boundary", "end")
	}
	data, err := (parquetEncoding{}).MarshalLogs(logs)
	if err != nil {
		t.Fatal(err)
	}
	file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if len(file.RowGroups()) != 1 {
		t.Fatalf("got %d row groups", len(file.RowGroups()))
	}
	rows, err := parquet.Read[archiveRow](bytes.NewReader(data), int64(len(data)))
	if err != nil || len(rows) != 2*archiveChunkSize+1 {
		t.Fatalf("decoded %d rows: %v", len(rows), err)
	}
	for i, row := range rows {
		group, index := 0, i
		if i >= archiveChunkSize-1 {
			group, index = 1, i-(archiveChunkSize-1)
		}
		if row.Ordinal != int64(i) || row.Ints["index"] != int64(index) || row.ResourceInts["group"] != int64(group) || row.BatchID != rows[0].BatchID || row.IngestedAt != rows[0].IngestedAt {
			t.Fatalf("incorrect context or record at row %d", i)
		}
	}
}

type rejectionCount struct {
	noop.Int64Counter
	total int64
}

func (c *rejectionCount) Add(_ context.Context, n int64, _ ...metric.AddOption) { c.total += n }

func TestInvalidGroupsDoNotDiscardValidRecords(t *testing.T) {
	const attrs = `"attributes":[{"key":"x","value":{"intValue":"1"}},{"key":"x","value":{"intValue":"2"}}]`
	const invalid = `{"resourceLogs":[{"resource":{` + attrs + `},"scopeLogs":[{"logRecords":[{},{}]}]},
 {"scopeLogs":[{"scope":{` + attrs + `},"logRecords":[{},{}]},{"logRecords":[{` + attrs + `},{}]}]}]}`
	logs := plog.NewLogs()
	records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for range archiveChunkSize {
		records.AppendEmpty().Body().SetStr("before")
	}
	mixed, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs([]byte(invalid))
	if err != nil {
		t.Fatal(err)
	}
	mixed.ResourceLogs().At(1).ScopeLogs().At(1).LogRecords().At(1).Body().SetStr("after")
	mixed.ResourceLogs().MoveAndAppendTo(logs.ResourceLogs())
	counter := &rejectionCount{}
	data, err := (parquetEncoding{rejected: counter}).MarshalLogs(logs)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := parquet.Read[archiveRow](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != archiveChunkSize+1 || counter.total != 5 {
		t.Fatalf("got %d valid and %d rejected records", len(rows), counter.total)
	}
	for i, row := range rows {
		want := "before"
		if i == archiveChunkSize {
			want = "after"
		}
		if row.Ordinal != int64(i) || row.Body != want {
			t.Fatalf("incorrect row %d", i)
		}
	}
}

func TestHeaderRedactionAndAuthorizationScope(t *testing.T) {
	logs := plog.NewLogs()
	for i := range 2 {
		group := logs.ResourceLogs().AppendEmpty()
		attrs := group.Resource().Attributes()
		attrs.PutStr("k8s.cluster.name", "prod")
		attrs.PutEmptyMap("k8s.namespace.name").PutStr("authorization", "secret")
		if i == 0 {
			attrs.PutEmptyMap("k8s.cluster.name").PutStr("authorization", "secret")
		}
		attrs.PutStr("HTTP.Request.Header.X-API-Key", "secret")
		scope := group.ScopeLogs().AppendEmpty()
		scope.Scope().Attributes().PutStr("http.response.header.Proxy-Authorization", "secret")
		rec := scope.LogRecords().AppendEmpty()
		rec.Attributes().PutEmptySlice("http.request.header.authorization").AppendEmpty().SetStr("secret")
		body := rec.Body().SetEmptyMap()
		body.PutStr("http.response.header.api-key", "secret")
		body.PutStr("http.request.header.content-type", "text/plain")
	}
	data, err := (parquetEncoding{}).MarshalLogs(logs)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := parquet.Read[archiveRow](bytes.NewReader(data), int64(len(data)))
	if err != nil || len(rows) != 2 {
		t.Fatalf("read %d rows: %v", len(rows), err)
	}
	for i, row := range rows {
		hot := logfields.AuthScope(logs.ResourceLogs().At(i).Resource().Attributes())
		want := []string{}
		if i == 1 {
			want = []string{"k8s.cluster.name:prod"}
		}
		if !slices.Equal(hot, want) || !slices.Equal(row.AuthScope, want) {
			t.Fatalf("hot %v cold %v, want %v", hot, row.AuthScope, want)
		}
		const wantBody = `{"kvlistValue":{"values":[{"key":"http.request.header.content-type","value":{"stringValue":"text/plain"}}]}}`
		_, hasKey := row.ResourceStrings["HTTP.Request.Header.X-API-Key"]
		if hasKey || len(row.ScopeStrings) != 0 || len(row.Other) != 0 || row.BodyOther != wantBody {
			t.Fatalf("incorrect header redaction at row %d", i)
		}
	}
}

func TestArchiveScopeMatchesHotForNumericAndStructuredNames(t *testing.T) {
	const clusterKey, nsKey = "k8s.cluster.name", "k8s.namespace.name"
	tests := []struct {
		name               string
		cluster, namespace any
		want               []string
	}{
		{"numeric namespace", "prod", int64(42), []string{"k8s.cluster.name:prod", "k8s.scope:prod/42"}},
		{"text namespace", "prod", "42", []string{"k8s.cluster.name:prod", "k8s.scope:prod/42"}},
		{"numeric cluster", int64(7), "api", []string{"k8s.cluster.name:7", "k8s.scope:7/api"}},
		{"ordinary map", "prod", map[string]any{"name": "api"}, []string{"k8s.cluster.name:prod", `k8s.scope:prod/{"name":"api"}`}},
		{"nested credential", "prod", []any{map[string]any{"http.request.header.authorization": "fixture"}}, []string{"k8s.cluster.name:prod"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logs := plog.NewLogs()
			resource := logs.ResourceLogs().AppendEmpty()
			attrs := resource.Resource().Attributes()
			if err := attrs.FromRaw(map[string]any{clusterKey: tc.cluster, nsKey: tc.namespace}); err != nil {
				t.Fatal(err)
			}
			resource.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			data, err := (parquetEncoding{}).MarshalLogs(logs)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := parquet.Read[archiveRow](bytes.NewReader(data), int64(len(data)))
			if err != nil || len(rows) != 1 {
				t.Fatalf("read %d rows: %v", len(rows), err)
			}
			if hot := logfields.AuthScope(attrs); !slices.Equal(hot, tc.want) || !slices.Equal(rows[0].AuthScope, tc.want) {
				t.Fatalf("hot %v, cold %v, want %v", hot, rows[0].AuthScope, tc.want)
			}
		})
	}
}

func TestResourceRefMatchesHotBeforeRedaction(t *testing.T) {
	logs := plog.NewLogs()
	top := logs.ResourceLogs().AppendEmpty()
	top.Resource().Attributes().PutStr("service.name", "api")
	top.Resource().Attributes().PutStr("authorization", "synthetic")
	top.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()

	nested := logs.ResourceLogs().AppendEmpty()
	entry := nested.Resource().Attributes().PutEmptySlice("context").AppendEmpty().SetEmptyMap()
	entry.PutStr("X-Api-Key", "synthetic")
	entry.PutStr("keep", "ok")
	nested.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()

	data, err := (parquetEncoding{}).MarshalLogs(logs)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := parquet.Read[archiveRow](bytes.NewReader(data), int64(len(data)))
	if err != nil || len(rows) != 2 {
		t.Fatalf("decoded %d rows: %v", len(rows), err)
	}
	// UUIDs from the hot exporter for the same two input resources.
	for i, want := range []string{"dcd95b59-669e-a68a-0f7e-bd762f865b5d", "f6582884-ebab-50c4-5ea6-19c94238195d"} {
		if got := uuid.UUID(rows[i].ResourceRef).String(); got != want {
			t.Errorf("row %d ResourceRef = %s, hot ResourceRef = %s", i, got, want)
		}
	}
	if !reflect.DeepEqual(rows[0].ResourceStrings, map[string]string{"service.name": "api"}) {
		t.Error("unexpected top-level resource attributes after redaction")
	}
	if rows[1].ResourceOther["context"] != `{"arrayValue":{"values":[{"kvlistValue":{"values":[{"key":"keep","value":{"stringValue":"ok"}}]}}]}}` {
		t.Error("unexpected nested resource attributes after redaction")
	}
}

func TestOriginalFieldsSurviveNormalization(t *testing.T) {
	logs := plog.NewLogs()
	rl := logs.ResourceLogs().AppendEmpty()
	sl := rl.ScopeLogs().AppendEmpty()
	record := sl.LogRecords().AppendEmpty()
	record.SetTimestamp(math.MaxUint64)
	record.SetSeverityNumber(-1)
	record.Body().SetStr("")
	for _, kind := range []string{"missing", "empty", "int"} {
		a := rl.Resource().Attributes()
		switch kind {
		case "empty":
			a.PutStr("service.name", "")
		case "int":
			a.PutInt("service.name", 17)
		}
		data, err := (parquetEncoding{}).MarshalLogs(logs)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := parquet.Read[archiveRow](bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		row := rows[0]
		raw, present := row.ResourceStrings["service.name"]
		if row.SourceUnixNano != math.MaxUint64 || row.SeverityNumber != 0 || row.OriginalSeverityNumber != -1 ||
			row.BodyOther != `{"stringValue":""}` || row.ServiceName != "unknown_service" ||
			present != (kind == "empty") || raw != "" || (kind == "int" && row.ResourceInts["service.name"] != 17) {
			t.Fatalf("lost original values for %s", kind)
		}
	}
}

func TestQueryableParquetFixture(t *testing.T) {
	input := fixtureLogs(t)
	rl := input.ResourceLogs().At(0)
	rl.Resource().Attributes().PutStr("k8s.namespace.name", "kube-system")
	rl.Resource().Attributes().PutStr("container.id", "fixture-container")
	sl := rl.ScopeLogs().At(0)
	record := sl.LogRecords().At(0)
	record.Attributes().PutBool("sampled", true)
	sl.Scope().Attributes().PutInt("revision", 3)
	record.Body().SetStr("container started")
	single := plog.NewLogRecordSlice()
	record.CopyTo(single.AppendEmpty())
	single.CopyTo(sl.LogRecords())
	body, err := (parquetEncoding{}).marshalLogs(input, "00000000-0000-0000-0000-000000000001", 1796039999123456789)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("testdata", "archive-schema-v1.parquet")
	if os.Getenv("UPDATE_ARCHIVE_FIXTURE") == "1" {
		if err := os.WriteFile(path, body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	frozen, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, data := range [][]byte{body, frozen} {
		file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		if file.Schema().String() != parquet.SchemaOf(archiveRow{}).String() {
			t.Fatal("v1 schema changed")
		}
		rows, err := parquet.Read[archiveRow](bytes.NewReader(data), int64(len(data)))
		if err != nil || len(rows) != 1 {
			t.Fatalf("read v1 fixture: %v", err)
		}
		got := rows[0]
		if got.SchemaVersion != schemaVersion || got.ResourceStrings["container.id"] != "fixture-container" ||
			got.ResourceStrings["k8s.namespace.name"] != "kube-system" || got.Body != "container started" ||
			!got.Bools["sampled"] || got.Ints["large"] != math.MaxInt64 || got.ScopeInts["revision"] != 3 || got.Timestamp != 1796039999123456789 {
			t.Fatal("query column mismatch")
		}
		if _, exists := got.ResourceStrings["sts_api_key"]; exists {
			t.Fatal("projected transport credential")
		}
	}
}
