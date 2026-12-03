package stsarchiveparquetencoding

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

func sanitizedAttributes(attrs pcommon.Map) pcommon.Map {
	clean := pcommon.NewMap()
	attrs.CopyTo(clean)
	sanitizeMap(clean)
	return clean
}

func (row *archiveRow) setResource(resource plog.ResourceLogs) error {
	clean := sanitizedAttributes(resource.Resource().Attributes())
	res, err := logfields.EncodeAttributes(clean)
	if err != nil {
		return err
	}
	attrs, service, err := logfields.NormalizeResource(clean)
	if err != nil {
		// Preserve non-string service.name in its original typed map.
		attrs, service = clean, "unknown_service"
	}
	row.ResourceEntityRefs = entityRefs(resource.Resource())
	row.ResourceSchemaURL = resource.SchemaUrl()
	row.ResourceDroppedAttributesCount = resource.Resource().DroppedAttributesCount()
	row.ResourceRef = logfields.ResourceRef(attrs, res)
	row.ServiceName = service
	row.AuthScope = logfields.AuthScope(clean)
	row.ResourceStrings, row.ResourceInts, row.ResourceDoubles = res.Strings, res.Ints, res.Doubles
	row.ResourceBools, row.ResourceOther = res.Bools, res.Other
	return nil
}

func (row *archiveRow) setScope(scope plog.ScopeLogs) error {
	attrs, err := logfields.EncodeAttributes(sanitizedAttributes(scope.Scope().Attributes()))
	if err != nil {
		return err
	}
	row.ScopeSchemaURL = scope.SchemaUrl()
	row.ScopeDroppedAttributesCount = scope.Scope().DroppedAttributesCount()
	row.ScopeName = scope.Scope().Name()
	row.ScopeVersion = scope.Scope().Version()
	row.ScopeStrings, row.ScopeInts, row.ScopeDoubles = attrs.Strings, attrs.Ints, attrs.Doubles
	row.ScopeBools, row.ScopeOther = attrs.Bools, attrs.Other
	return nil
}

func (row *archiveRow) setRecord(record plog.LogRecord, ordinal int64) error {
	attrs, err := logfields.EncodeAttributes(sanitizedAttributes(record.Attributes()))
	if err != nil {
		return err
	}
	value := record.Body()
	if value.Type() == pcommon.ValueTypeMap || value.Type() == pcommon.ValueTypeSlice {
		clean := pcommon.NewValueEmpty()
		value.CopyTo(clean)
		sanitizeValue(clean)
		value = clean
	}
	row.Body, row.BodyOther, err = logfields.Body(value)
	if err != nil {
		return err
	}
	severity, _ := logfields.SeverityNumber(record.SeverityNumber())
	row.Ordinal = ordinal
	row.EventName = record.EventName()
	row.DroppedAttributesCount = record.DroppedAttributesCount()
	row.Flags = uint32(record.Flags())
	row.OriginalSeverityNumber = int32(record.SeverityNumber())
	row.TraceID = record.TraceID()
	row.SpanID = record.SpanID()
	row.TraceFlags = uint32(record.Flags() & 0xff)
	row.SeverityNumber = uint32(severity)
	row.SeverityText = record.SeverityText()
	row.SourceTimestamp = record.Timestamp().AsTime().UnixNano()
	row.ObservedTimestamp = record.ObservedTimestamp().AsTime().UnixNano()
	row.SourceUnixNano = uint64(record.Timestamp())
	row.ObservedUnixNano = uint64(record.ObservedTimestamp())
	row.Strings, row.Ints, row.Doubles = attrs.Strings, attrs.Ints, attrs.Doubles
	row.Bools, row.Other = attrs.Bools, attrs.Other
	switch {
	case record.Timestamp() != 0:
		row.Timestamp, row.TimestampSource = row.SourceTimestamp, "source"
	case record.ObservedTimestamp() != 0:
		row.Timestamp, row.TimestampSource = row.ObservedTimestamp, "observed"
	default:
		row.TimestampSource = "missing"
	}
	return nil
}

func encodeRows(rows []archiveRow) ([]byte, error) {
	var output bytes.Buffer
	if err := parquet.Write(&output, rows, parquet.MaxRowsPerRowGroup(int64(len(rows)))); err != nil {
		return nil, errors.New("cannot encode archive Parquet")
	}
	file, err := parquet.OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()))
	if err != nil || file.NumRows() != int64(len(rows)) {
		return nil, errors.New("archive Parquet verification failed")
	}
	return output.Bytes(), nil
}
