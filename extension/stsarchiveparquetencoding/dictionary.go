package stsarchiveparquetencoding

import (
	"reflect"

	"github.com/parquet-go/parquet-go"
	"github.com/stackvista/sts-opentelemetry-collector/exporter/clickhousestsexporter/logfields"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// The logical schema and column order must match for all four encodings.
//
//nolint:gochecknoglobals // Immutable writer schemas shared across exports.
var resourceStringSchemas = func() [2][2]*parquet.Schema {
	row := reflect.TypeFor[archiveRow]()
	fields := make([]reflect.StructField, row.NumField())
	for i := range fields {
		fields[i] = row.Field(i)
	}
	resourceStrings, _ := row.FieldByName("ResourceStrings")
	field := &fields[resourceStrings.Index[0]]
	var schemas [2][2]*parquet.Schema
	for keys := range schemas {
		for values := range schemas[keys] {
			field.Tag = resourceStrings.Tag
			if keys == 1 {
				field.Tag += ` parquet-key:",dict"`
			}
			if values == 1 {
				field.Tag += ` parquet-value:",dict"`
			}
			model := reflect.New(reflect.StructOf(fields)).Interface()
			schemas[keys][values] = parquet.NewSchema(row.Name(), parquet.SchemaOf(model))
		}
	}
	return schemas
}()

type stringSample struct {
	seen          map[string]struct{}
	repeatedBytes int
	count         int
}

func (s *stringSample) observe(value string) {
	s.count++
	if _, exists := s.seen[value]; exists {
		s.repeatedBytes += len(value) + 4 // PLAIN byte arrays have a four-byte length.
	} else {
		s.seen[value] = struct{}{}
	}
}

func (s *stringSample) useDictionary() int {
	// Allow for indices and the writer's per-distinct-value lookup overhead.
	if s.repeatedBytes > 4*s.count+32*len(s.seen) {
		return 1
	}
	return 0
}

func resourceStringSchema(logs plog.Logs, count int) *parquet.Schema {
	const maxRows, maxEntriesPerRow = 64, 16
	keys := stringSample{seen: make(map[string]struct{})}
	values := stringSample{seen: make(map[string]struct{})}
	samples := min(count, maxRows)
	var start, sample int
resources:
	for _, resource := range logs.ResourceLogs().All() {
		attrs := resource.Resource().Attributes()
		for _, scope := range resource.ScopeLogs().All() {
			records := scope.LogRecords()
			end := start + records.Len()
			for sample < samples {
				pos := int(int64(sample) * int64(count) / int64(samples))
				if pos >= end {
					break
				}
				sample++
				if isObserverTopology(scope.Scope().Name(), records.At(pos-start)) {
					continue
				}
				entries := 0
				for key, value := range attrs.All() {
					if value.Type() == pcommon.ValueTypeStr && !logfields.IsCredentialKey(key) {
						keys.observe(key)
						values.observe(value.Str())
						entries++
						if entries == maxEntriesPerRow {
							break
						}
					}
				}
			}
			if sample == samples {
				break resources
			}
			start = end
		}
	}
	return resourceStringSchemas[keys.useDictionary()][values.useDictionary()]
}
