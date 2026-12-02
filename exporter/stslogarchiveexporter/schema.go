package stslogarchiveexporter

import (
	"bytes"
	"errors"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/stackvista/sts-opentelemetry-collector/exporter/clickhousestsexporter/logfields"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/xpdata/entity"
)

const schemaVersion = "archive-schema-v1"
const policyVersion = "logs-v1"

type resourceEntityRef struct {
	SchemaURL       string   `parquet:"SchemaUrl"`
	Type            string   `parquet:"Type"`
	IDKeys          []string `parquet:"IdKeys,list"`
	DescriptionKeys []string `parquet:"DescriptionKeys,list"`
}

func entityRefs(resource pcommon.Resource) []resourceEntityRef {
	refs := entity.ResourceEntityRefs(resource)
	result := make([]resourceEntityRef, refs.Len())
	for i := range result {
		ref := refs.At(i)
		result[i] = resourceEntityRef{
			SchemaURL: ref.SchemaUrl(), Type: ref.Type(),
			IDKeys: ref.IdKeys().AsRaw(), DescriptionKeys: ref.DescriptionKeys().AsRaw(),
		}
	}
	return result
}

// Column names match the hot log facts, with resource attributes stored inline.
type archiveRow struct {
	ResourceEntityRefs             []resourceEntityRef `parquet:"ResourceEntityRefs,list"`
	SchemaVersion                  string              `parquet:"schema_version"`
	PolicyVersion                  string              `parquet:"policy_version"`
	BatchID                        string              `parquet:"batch_id"`
	Ordinal                        int64               `parquet:"ordinal"`
	SourceUnixNano                 uint64              `parquet:"source_unix_nano"`
	ObservedUnixNano               uint64              `parquet:"observed_unix_nano"`
	EventName                      string              `parquet:"EventName"`
	AuthScope                      []string            `parquet:"AuthScope,list"`
	ResourceRef                    [16]byte            `parquet:"ResourceRef,uuid"`
	TraceID                        [16]byte            `parquet:"TraceId"`
	SpanID                         [8]byte             `parquet:"SpanId"`
	TraceFlags                     uint32              `parquet:"TraceFlags"`
	SeverityNumber                 uint32              `parquet:"SeverityNumber"`
	ScopeName                      string              `parquet:"ScopeName"`
	ScopeVersion                   string              `parquet:"ScopeVersion"`
	ServiceName                    string              `parquet:"ServiceName"`
	SeverityText                   string              `parquet:"SeverityText"`
	Body                           string              `parquet:"Body"`
	BodyOther                      string              `parquet:"BodyOther"`
	TimestampSource                string              `parquet:"TimestampSource"`
	Timestamp                      int64               `parquet:"Timestamp,timestamp(nanosecond:utc)"`
	SourceTimestamp                int64               `parquet:"SourceTimestamp,timestamp(nanosecond:utc)"`
	ObservedTimestamp              int64               `parquet:"ObservedTimestamp,timestamp(nanosecond:utc)"`
	IngestedAt                     int64               `parquet:"IngestedAt,timestamp(nanosecond:utc)"`
	ResourceStrings                map[string]string   `parquet:"ResourceStrings"`
	ResourceInts                   map[string]int64    `parquet:"ResourceInts"`
	ResourceDoubles                map[string]float64  `parquet:"ResourceDoubles"`
	ResourceBools                  map[string]bool     `parquet:"ResourceBools"`
	ResourceOther                  map[string]string   `parquet:"ResourceOther"`
	ScopeStrings                   map[string]string   `parquet:"ScopeStrings"`
	ScopeInts                      map[string]int64    `parquet:"ScopeInts"`
	ScopeDoubles                   map[string]float64  `parquet:"ScopeDoubles"`
	ScopeBools                     map[string]bool     `parquet:"ScopeBools"`
	ScopeOther                     map[string]string   `parquet:"ScopeOther"`
	Strings                        map[string]string   `parquet:"Strings"`
	Ints                           map[string]int64    `parquet:"Ints"`
	Doubles                        map[string]float64  `parquet:"Doubles"`
	Bools                          map[string]bool     `parquet:"Bools"`
	Other                          map[string]string   `parquet:"Other"`
	ResourceSchemaURL              string              `parquet:"ResourceSchemaUrl"`
	ScopeSchemaURL                 string              `parquet:"ScopeSchemaUrl"`
	ResourceDroppedAttributesCount uint32              `parquet:"ResourceDroppedAttributesCount"`
	ScopeDroppedAttributesCount    uint32              `parquet:"ScopeDroppedAttributesCount"`
	DroppedAttributesCount         uint32              `parquet:"DroppedAttributesCount"`
	Flags                          uint32              `parquet:"Flags"`
	OriginalSeverityNumber         int32               `parquet:"OriginalSeverityNumber"`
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
) (archiveRow, int, error) {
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
	res, err := logfields.EncodeAttributes(rl.Resource().Attributes())
	if err != nil {
		return archiveRow{}, 0, err
	}
	attrs, service, err := logfields.NormalizeResource(rl.Resource().Attributes())
	if err != nil {
		// Preserve non-string service.name in its original typed map.
		attrs, service = rl.Resource().Attributes(), "unknown_service"
	}
	sc, err := logfields.EncodeAttributes(sl.Scope().Attributes())
	if err != nil {
		return archiveRow{}, 0, err
	}
	cleanRecord := sl.LogRecords().At(0)
	rec, err := logfields.EncodeAttributes(cleanRecord.Attributes())
	if err != nil {
		return archiveRow{}, 0, err
	}
	body, bodyOther, err := logfields.Body(cleanRecord.Body())
	if err != nil {
		return archiveRow{}, 0, err
	}
	severity, _ := logfields.SeverityNumber(record.SeverityNumber())
	row := archiveRow{
		ResourceEntityRefs:             entityRefs(rl.Resource()),
		ResourceSchemaURL:              rl.SchemaUrl(),
		ScopeSchemaURL:                 sl.SchemaUrl(),
		ResourceDroppedAttributesCount: rl.Resource().DroppedAttributesCount(),
		ScopeDroppedAttributesCount:    sl.Scope().DroppedAttributesCount(),
		DroppedAttributesCount:         record.DroppedAttributesCount(),
		Flags:                          uint32(record.Flags()),
		OriginalSeverityNumber:         int32(record.SeverityNumber()),
		ResourceRef:                    logfields.ResourceRef(attrs, res),
		ServiceName:                    service,
		TraceID:                        record.TraceID(),
		SpanID:                         record.SpanID(),
		TraceFlags:                     uint32(record.Flags() & 0xff),
		SeverityNumber:                 uint32(severity),
		SeverityText:                   record.SeverityText(),
		Body:                           body,
		BodyOther:                      bodyOther,
		ScopeName:                      sl.Scope().Name(),
		ScopeVersion:                   sl.Scope().Version(),
		SourceTimestamp:                record.Timestamp().AsTime().UnixNano(),
		ObservedTimestamp:              record.ObservedTimestamp().AsTime().UnixNano(),
		IngestedAt:                     ingested,
		ResourceStrings:                res.Strings,
		ResourceInts:                   res.Ints,
		ResourceDoubles:                res.Doubles,
		ResourceBools:                  res.Bools,
		ResourceOther:                  res.Other,
		ScopeStrings:                   sc.Strings,
		ScopeInts:                      sc.Ints,
		ScopeDoubles:                   sc.Doubles,
		ScopeBools:                     sc.Bools,
		ScopeOther:                     sc.Other,
		Strings:                        rec.Strings,
		Ints:                           rec.Ints,
		Doubles:                        rec.Doubles,
		Bools:                          rec.Bools,
		Other:                          rec.Other,
		SchemaVersion:                  schemaVersion,
		PolicyVersion:                  policyVersion,
		BatchID:                        batchID,
		Ordinal:                        ordinal,
		SourceUnixNano:                 uint64(record.Timestamp()),
		ObservedUnixNano:               uint64(record.ObservedTimestamp()),
		EventName:                      record.EventName(),
		AuthScope:                      authScope(rl.Resource().Attributes()),
	}
	switch {
	case record.Timestamp() != 0:
		row.Timestamp, row.TimestampSource = row.SourceTimestamp, "source"
	case record.ObservedTimestamp() != 0:
		row.Timestamp, row.TimestampSource = row.ObservedTimestamp, "observed"
	default:
		row.TimestampSource = "missing"
	}
	return row, (&plog.ProtoMarshaler{}).LogsSize(selected) + 512, nil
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
