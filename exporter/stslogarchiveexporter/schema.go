package stslogarchiveexporter

import (
	"bytes"
	"errors"
	"strings"

	"github.com/parquet-go/parquet-go"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

const schemaVersion = "archive-schema-v1"
const policyVersion = "logs-v1"

// The protobuf payload is the lossless, independent archive representation.
type archiveRow struct {
	SchemaVersion    string   `parquet:"schema_version"`
	PolicyVersion    string   `parquet:"policy_version"`
	BatchID          string   `parquet:"batch_id"`
	Ordinal          int64    `parquet:"ordinal"`
	IngestedUnixNano int64    `parquet:"ingested_unix_nano"`
	SourceUnixNano   uint64   `parquet:"source_unix_nano"`
	ObservedUnixNano uint64   `parquet:"observed_unix_nano"`
	QueryUnixNano    uint64   `parquet:"query_unix_nano"`
	QueryTimeSource  string   `parquet:"query_time_source"`
	EventName        string   `parquet:"event_name"`
	AuthScope        []string `parquet:"auth_scope,list"`
	OTLP             []byte   `parquet:"otlp"`
}

const observerScope = "github.com/stackvista/sts-opentelemetry-collector/receiver/k8sresourcereceiver"

func isObserverTopology(scope string, record plog.LogRecord) bool {
	if scope != observerScope {
		return false
	}
	attrs := record.Attributes()
	domain, ok := attrs.Get("event.domain")
	if !ok || domain.Str() != "k8s" {
		return false
	}
	switch record.EventName() {
	case "KubernetesSnapshotBoundary":
		_, hasBoundary := attrs.Get("k8s.snapshot.boundary")
		return hasBoundary
	case "KubernetesObjectEvent", "KubernetesCustomResourceEvent", "KubernetesCustomResourceDefinitionEvent":
		kind, hasKind := attrs.Get("k8s.resource.kind")
		group, hasGroup := attrs.Get("k8s.resource.group")
		if !hasKind || !hasGroup {
			return false
		}
		// Core and events.k8s.io Event objects remain eligible for event routing.
		return kind.Str() != "Event" || (group.Str() != "" && group.Str() != "events.k8s.io")
	default:
		return false
	}
}

func credentialKey(key string) bool {
	switch strings.ToLower(strings.ReplaceAll(key, "-", "_")) {
	case "sts_api_key", "client_sts_api_key", "server_sts_api_key",
		"authorization", "proxy_authorization", "sts_tenant", "x_api_key", "api_key":
		return true
	default:
		return false
	}
}

func sanitizeMap(attrs pcommon.Map) {
	attrs.RemoveIf(func(key string, value pcommon.Value) bool {
		if credentialKey(key) {
			return true
		}
		sanitizeValue(value)
		return false
	})
}

func sanitizeValue(value pcommon.Value) {
	switch value.Type() {
	case pcommon.ValueTypeMap:
		sanitizeMap(value.Map())
	case pcommon.ValueTypeSlice:
		for _, nested := range value.Slice().All() {
			sanitizeValue(nested)
		}
	default:
	}
}

func authScope(attrs pcommon.Map) []string {
	cluster, ok := attrs.Get("k8s.cluster.name")
	if !ok {
		return []string{}
	}
	result := []string{"k8s.cluster.name:" + cluster.AsString()}
	if namespace, exists := attrs.Get("k8s.namespace.name"); exists {
		result = append(result, "k8s.scope:"+cluster.AsString()+"/"+namespace.AsString())
	}
	return result
}

func makeRow(resource plog.ResourceLogs, scope plog.ScopeLogs, record plog.LogRecord,
	batchID string, ordinal, ingested int64,
) (archiveRow, error) {
	selected := plog.NewLogs()
	rl := selected.ResourceLogs().AppendEmpty()
	resource.Resource().CopyTo(rl.Resource())
	rl.SetSchemaUrl(resource.SchemaUrl())
	sl := rl.ScopeLogs().AppendEmpty()
	scope.Scope().CopyTo(sl.Scope())
	sl.SetSchemaUrl(scope.SchemaUrl())
	record.CopyTo(sl.LogRecords().AppendEmpty())
	sanitizeMap(rl.Resource().Attributes())
	sanitizeMap(sl.Scope().Attributes())
	sanitizeMap(sl.LogRecords().At(0).Attributes())
	sanitizeValue(sl.LogRecords().At(0).Body())
	payload, err := (&plog.ProtoMarshaler{}).MarshalLogs(selected)
	if err != nil {
		return archiveRow{}, errors.New("cannot encode archive OTLP payload")
	}
	row := archiveRow{
		SchemaVersion: schemaVersion, PolicyVersion: policyVersion,
		BatchID: batchID, Ordinal: ordinal, IngestedUnixNano: ingested,
		SourceUnixNano: uint64(record.Timestamp()), ObservedUnixNano: uint64(record.ObservedTimestamp()),
		EventName: record.EventName(), AuthScope: authScope(rl.Resource().Attributes()), OTLP: payload,
	}
	switch {
	case record.Timestamp() != 0:
		row.QueryUnixNano, row.QueryTimeSource = uint64(record.Timestamp()), "source"
	case record.ObservedTimestamp() != 0:
		row.QueryUnixNano, row.QueryTimeSource = uint64(record.ObservedTimestamp()), "observed"
	default:
		row.QueryTimeSource = "missing"
	}
	return row, nil
}

func encodeRows(rows []archiveRow) ([]byte, error) {
	var output bytes.Buffer
	writer := parquet.NewGenericWriter[archiveRow](&output, parquet.MaxRowsPerRowGroup(int64(len(rows))))
	if _, err := writer.Write(rows); err != nil {
		return nil, errors.New("cannot encode archive Parquet")
	}
	if err := writer.Close(); err != nil {
		return nil, errors.New("cannot seal archive Parquet")
	}
	file, err := parquet.OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()))
	if err != nil || file.NumRows() != int64(len(rows)) {
		return nil, errors.New("archive Parquet verification failed")
	}
	return output.Bytes(), nil
}
