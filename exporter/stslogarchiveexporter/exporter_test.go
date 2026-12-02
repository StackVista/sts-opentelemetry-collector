//nolint:goconst,testpackage // Inject stores and keep protocol fixture values at their assertions.
package stslogarchiveexporter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/parquet-go/parquet-go"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type memoryStore struct {
	objects     map[string][]byte
	operations  []string
	failData    bool
	failCommit  bool
	ambiguous   bool
	corruptRead bool
}

func (s *memoryStore) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	key := aws.ToString(in.Key)
	s.operations = append(s.operations, "put "+key)
	if aws.ToString(in.IfNoneMatch) != "*" || in.ChecksumSHA256 == nil {
		return nil, errors.New("unsafe write")
	}
	if (s.failData && strings.HasSuffix(key, ".parquet")) || (s.failCommit && strings.HasSuffix(key, ".json")) {
		return nil, errors.New("denied")
	}
	if _, exists := s.objects[key]; exists {
		return nil, errors.New("precondition failed")
	}
	body, _ := io.ReadAll(in.Body)
	s.objects[key] = body
	if s.ambiguous {
		return nil, errors.New("lost response")
	}
	return &s3.PutObjectOutput{}, nil
}

func (s *memoryStore) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	key := aws.ToString(in.Key)
	s.operations = append(s.operations, "get "+key)
	body, exists := s.objects[key]
	if !exists {
		return nil, errors.New("not found")
	}
	if s.corruptRead {
		body = []byte("corrupt")
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(body))}, nil
}

func validConfig() *Config {
	cfg := createDefaultConfig().(*Config) //nolint:forcetypeassert // Factory fixture uses its concrete config.
	cfg.Bucket, cfg.Region, cfg.Prefix = "archive-fixture", "eu-west-1", "installations/fixture/logs"
	return cfg
}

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

func newTestWriter() (*archiveWriter, *memoryStore) {
	store := &memoryStore{objects: map[string][]byte{}}
	return &archiveWriter{cfg: *validConfig(), store: store}, store
}

func receiptContext() context.Context {
	return context.WithValue(context.Background(), receiptTimeKey{}, time.Unix(1796039999, 123456789).UTC())
}

func TestPublicationPreservesTypedOTLP(t *testing.T) {
	writer, store := newTestWriter()
	writer.cfg.MaxRecordsPerFile = 1
	input := fixtureLogs(t)
	original, _ := (&plog.ProtoMarshaler{}).MarshalLogs(input)
	if err := writer.pushLogs(receiptContext(), input); err != nil {
		t.Fatal(err)
	}
	unchanged, _ := (&plog.ProtoMarshaler{}).MarshalLogs(input)
	if !bytes.Equal(original, unchanged) {
		t.Fatal("archive mutated shared fan-out input")
	}
	var commit manifest
	for key, body := range store.objects {
		if strings.HasSuffix(key, "manifest.json") {
			if err := json.Unmarshal(body, &commit); err != nil {
				t.Fatal(err)
			}
		}
	}
	if commit.Rows != 3 || len(commit.Files) != 3 {
		t.Fatalf("unexpected manifest: %+v", commit)
	}
	base := "installations/fixture/logs/2026-11-30/" + commit.BatchID + "/"
	if _, ok := store.objects[base+"manifest.json"]; !ok {
		t.Fatal("manifest not published under the configured prefix")
	}
	for i, file := range commit.Files {
		if !strings.HasPrefix(file.Key, base+"data-") {
			t.Fatalf("unexpected archive key: %s", file.Key)
		}
		body := store.objects[file.Key]
		if checksum(body) != file.SHA256 || len(body) != file.Bytes {
			t.Fatal("manifest integrity mismatch")
		}
		reader := parquet.NewGenericReader[archiveRow](bytes.NewReader(body))
		rows := make([]archiveRow, 1)
		n, err := reader.Read(rows)
		if n != 1 || (err != nil && !errors.Is(err, io.EOF)) {
			t.Fatalf("read: %d %v", n, err)
		}
		row := rows[0]
		if row.Ordinal != int64(i) || row.SchemaVersion != schemaVersion {
			t.Fatalf("bad occurrence: %+v", row)
		}
		if !reflect.DeepEqual(row.AuthScope, []string{"k8s.cluster.name:cluster", "k8s.scope:cluster/namespace"}) {
			t.Fatalf("bad authorization scope: %v", row.AuthScope)
		}
		for _, attrs := range []map[string]string{row.ResourceStrings, row.ScopeStrings, row.Strings} {
			for key := range attrs {
				if credentialKey(key) {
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
		if i == 2 && (row.TimestampSource != "missing" || file.MissingQueryTimes != 1) {
			t.Fatal("missing clocks were replaced or discarded")
		}
	}
	if !strings.Contains(store.operations[len(store.operations)-1], "manifest.json") {
		t.Fatal("manifest was not verified last")
	}
}

func TestFailureAndAmbiguousPublication(t *testing.T) {
	const ambiguous = "ambiguous"
	for _, stage := range []string{"data", "manifest", "integrity", ambiguous} {
		t.Run(stage, func(t *testing.T) {
			writer, store := newTestWriter()
			store.failData, store.failCommit = stage == "data", stage == "manifest"
			store.corruptRead, store.ambiguous = stage == "integrity", stage == ambiguous
			err := writer.pushLogs(receiptContext(), fixtureLogs(t))
			if (err == nil) != (stage == ambiguous) {
				t.Fatalf("unexpected publication result: %v", err)
			}
			if stage == "data" || stage == "integrity" {
				for key := range store.objects {
					if strings.HasSuffix(key, "manifest.json") {
						t.Fatal("committed missing/corrupt data")
					}
				}
			}
		})
	}
}

func TestImmutableObjectConflict(t *testing.T) {
	writer, store := newTestWriter()
	ctx := context.Background()
	if err := writer.putImmutable(ctx, "fixed", []byte("first"), "application/octet-stream"); err != nil {
		t.Fatal(err)
	}
	if err := writer.putImmutable(ctx, "fixed", []byte("first"), "application/octet-stream"); err != nil {
		t.Fatal("identical retry rejected")
	}
	if err := writer.putImmutable(ctx, "fixed", []byte("changed"), "application/octet-stream"); err == nil {
		t.Fatal("conflicting retry accepted")
	}
	if string(store.objects["fixed"]) != "first" {
		t.Fatal("overwrote immutable data")
	}
}

func TestFileBoundsAndTopologyExclusion(t *testing.T) {
	writer, store := newTestWriter()
	writer.cfg.MaxBytesPerFile = 32768
	input := fixtureLogs(t)
	scope := input.ResourceLogs().At(0).ScopeLogs().AppendEmpty()
	scope.Scope().SetName(observerScope)
	topology := scope.LogRecords().AppendEmpty()
	topology.SetEventName("KubernetesObjectEvent")
	topology.Attributes().PutStr("event.domain", "k8s")
	topology.Attributes().PutStr("k8s.resource.kind", "Pod")
	topology.Attributes().PutStr("k8s.resource.group", "")
	topology.Body().SetStr(strings.Repeat("x", 40000))
	if err := writer.pushLogs(receiptContext(), input); err != nil {
		t.Fatal(err)
	}
	for key, data := range store.objects {
		if strings.HasSuffix(key, ".parquet") && len(data) > writer.cfg.MaxBytesPerFile {
			t.Fatal("encoded file exceeds configured bound")
		}
	}
	topology.SetEventName("application.large")
	if err := writer.pushLogs(receiptContext(), input); err == nil {
		t.Fatal("oversized application record acknowledged")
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

func TestVerifyObjectAcrossReadBoundaries(t *testing.T) {
	want := bytes.Repeat([]byte{'a'}, 65537)
	for _, got := range [][]byte{want, want[:len(want)-1], append(bytes.Clone(want), 'x'), append(bytes.Clone(want[:len(want)-1]), 'x')} {
		err := verifyObject(bytes.NewReader(got), want)
		if (err == nil) != bytes.Equal(got, want) {
			t.Fatalf("length %d: verification error %v", len(got), err)
		}
	}
}

func TestConfigRejectsUnsafeSettings(t *testing.T) {
	for _, mutate := range []func(*Config){
		func(c *Config) { c.Bucket = "" },
		func(c *Config) { c.Region = "" },
		func(c *Config) { c.Prefix = "logs/../other" },
		func(c *Config) { c.Endpoint = "https://user:password@example.org" },
		func(c *Config) { c.Timeout = 0 },
		func(c *Config) { c.MaxConcurrentRequests = 0 },
	} {
		cfg := validConfig()
		mutate(cfg)
		if err := cfg.Validate(); err == nil {
			t.Fatal("invalid configuration accepted")
		}
	}
	if err := confmap.NewFromStringMap(map[string]any{
		"sending_queue": map[string]any{"enabled": false},
	}).Unmarshal(validConfig()); err == nil {
		t.Fatal("archive queue can be disabled")
	}
}

func TestBestEffortExportWhileS3Blocked(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	entered, release := make(chan struct{}), make(chan struct{})
	var first sync.Once
	var mu sync.Mutex
	objects := map[string][]byte{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first.Do(func() {
			close(entered)
			<-release
		})
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			objects[r.URL.Path] = body
		case http.MethodGet:
			body, exists := objects[r.URL.Path]
			if !exists {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(body)
		}
	}))
	defer server.Close()
	cfg := validConfig()
	cfg.Endpoint, cfg.ForcePathStyle, cfg.MaxConcurrentRequests = server.URL, true, 1
	factory := NewFactory()
	settings := exportertest.NewNopSettings(factory.Type())
	core, observed := observer.New(zap.ErrorLevel)
	settings.Logger = zap.New(core)
	exp, err := factory.CreateLogs(t.Context(), settings, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := exp.Start(t.Context(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	drain := sync.OnceFunc(func() {
		close(release)
		if err := exp.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	})
	defer drain()
	input := fixtureLogs(t)
	done := make(chan error, 1)
	go func() {
		for range 65 {
			if err := exp.ConsumeLogs(t.Context(), input); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("archive intake blocked on S3 or queue capacity")
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("no request reached S3")
	}
	if entries := observed.All(); len(entries) != 1 || entries[0].ContextMap()["rejected_items"] != int64(input.LogRecordCount()) {
		t.Fatalf("expected one observable archive overflow, got %v", entries)
	}
	beforeRelease := time.Now().UnixNano()
	drain()
	mu.Lock()
	defer mu.Unlock()
	committed := 0
	for key, body := range objects {
		if strings.HasSuffix(key, "/manifest.json") {
			var m manifest
			if err := json.Unmarshal(body, &m); err != nil {
				t.Fatal(err)
			}
			if m.Rows != input.LogRecordCount() || m.IngestedUnixNano <= 0 || m.IngestedUnixNano > beforeRelease {
				t.Fatalf("invalid queued publication: %+v", m)
			}
			committed++
		}
	}
	if committed != 64 {
		t.Fatalf("published %d batches, want 64", committed)
	}
}

func TestManifestTimeBoundsUseUnsignedOTLPClocks(t *testing.T) {
	writer, store := newTestWriter()
	logs := plog.NewLogs()
	records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	sourced := records.AppendEmpty()
	sourced.SetTimestamp(math.MaxUint64)
	sourced.SetObservedTimestamp(1)
	records.AppendEmpty().SetObservedTimestamp(42)
	records.AppendEmpty()
	if err := writer.pushLogs(receiptContext(), logs); err != nil {
		t.Fatal(err)
	}
	for key, data := range store.objects {
		if strings.HasSuffix(key, "/manifest.json") {
			var m manifest
			if err := json.Unmarshal(data, &m); err != nil {
				t.Fatal(err)
			}
			if len(m.Files) != 1 {
				t.Fatalf("want one data file, got %d", len(m.Files))
			}
			f := m.Files[0]
			if f.MinQueryUnixNano != 42 || f.MaxQueryUnixNano != math.MaxUint64 || f.MissingQueryTimes != 1 {
				t.Fatalf("incorrect manifest time bounds: %+v", f)
			}
			return
		}
	}
	t.Fatal("missing manifest")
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
		row, _, err := makeRow(rl, sl, record, "batch", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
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
	row, _, err := makeRow(rl, sl, record, "00000000-0000-0000-0000-000000000001", 0, 1796039999123456789)
	if err != nil {
		t.Fatal(err)
	}
	body, err := encodeRows([]archiveRow{row})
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
		if file.Schema().String() != parquet.SchemaOf(row).String() {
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

func TestFrozenManifestFixture(t *testing.T) {
	body, err := os.ReadFile("testdata/archive-schema-v1.parquet")
	if err != nil {
		t.Fatal(err)
	}
	const clock = 1796039999123456789
	expected := manifest{
		SchemaVersion: "archive-schema-v1", PolicyVersion: policyVersion,
		BatchID: "00000000-0000-0000-0000-000000000001", IngestedUnixNano: clock, Rows: 1,
		Files: []manifestFile{{
			Key:    "installations/fixture/logs/2026-11-30/00000000-0000-0000-0000-000000000001/data-000000.parquet",
			SHA256: checksum(body), Bytes: len(body), Rows: 1, MinQueryUnixNano: clock, MaxQueryUnixNano: clock,
		}},
	}
	encoded, err := json.Marshal(expected)
	if err != nil {
		t.Fatal(err)
	}
	const path = "testdata/archive-schema-v1.manifest.json"
	if os.Getenv("UPDATE_ARCHIVE_FIXTURE") == "1" {
		pretty, err := json.MarshalIndent(expected, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(pretty, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
	frozen, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, frozen); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, compact.Bytes()) {
		t.Fatal("archive manifest contract changed")
	}
}
