//nolint:testpackage // Exercise the archive marshaler and inspect on-disk encodings.
package stsarchiveparquetencoding

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strconv"
	"testing"

	"github.com/parquet-go/parquet-go"
	"go.opentelemetry.io/collector/pdata/plog"
)

func TestResourceStringDictionary(t *testing.T) {
	for _, repeatedKeys := range []bool{true, false} {
		for _, repeatedValues := range []bool{true, false} {
			t.Run(fmt.Sprintf("keys=%t/values=%t", repeatedKeys, repeatedValues), func(t *testing.T) {
				logs := plog.NewLogs()
				want := make([][2]string, 96)
				for i := range want {
					key, value := "attribute", "some resource value"
					if !repeatedKeys {
						key += strconv.Itoa(i)
					}
					if !repeatedValues {
						value += strconv.Itoa(i)
					}
					resource := logs.ResourceLogs().AppendEmpty()
					resource.Resource().Attributes().PutStr(key, value)
					resource.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
					want[i] = [2]string{key, value}
				}
				data, err := (parquetEncoding{}).MarshalLogs(logs)
				if err != nil {
					t.Fatal(err)
				}
				file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
				if err != nil {
					t.Fatal(err)
				}
				for leaf, expected := range map[string]bool{"key": repeatedKeys, "value": repeatedValues} {
					column, found := file.Schema().Lookup("ResourceStrings", "key_value", leaf)
					if !found {
						t.Fatalf("missing ResourceStrings %s column", leaf)
					}
					metadata := file.Metadata().RowGroups[0].Columns[column.ColumnIndex].MetaData
					if got := metadata.DictionaryPageOffset > 0; got != expected {
						t.Errorf("%s dictionary present = %t, want %t", leaf, got, expected)
					}
				}
				rows, err := parquet.Read[archiveRow](bytes.NewReader(data), int64(len(data)))
				if err != nil || len(rows) != len(want) {
					t.Fatalf("decoded %d rows: %v", len(rows), err)
				}
				for i, pair := range want {
					if rows[i].ResourceStrings[pair[0]] != pair[1] {
						t.Fatalf("row %d lost resource attribute", i)
					}
				}
			})
		}
	}
}

func TestDictionarySampleSpansChunks(t *testing.T) {
	logs := plog.NewLogs()
	shared := logs.ResourceLogs().AppendEmpty()
	shared.Resource().Attributes().PutStr("attribute", "repeated")
	records := shared.ScopeLogs().AppendEmpty().LogRecords()
	for range archiveChunkSize {
		records.AppendEmpty()
	}
	for i := range archiveChunkSize {
		resource := logs.ResourceLogs().AppendEmpty()
		resource.Resource().Attributes().PutStr("attribute", strconv.Itoa(i))
		resource.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	}
	// Repeated keys throughout, distinct values in the second half.
	if resourceStringSchema(logs, logs.LogRecordCount()) != resourceStringSchemas[1][0] {
		t.Fatal("expected a dictionary only for keys")
	}
}

func BenchmarkResourceStringArchive(b *testing.B) {
	for _, resourceCount := range []int{1, 270} {
		b.Run(fmt.Sprintf("resources=%d", resourceCount), func(b *testing.B) {
			logs := plog.NewLogs()
			for range resourceCount {
				resource := logs.ResourceLogs().AppendEmpty()
				raw := make([]byte, 24<<10)
				if _, err := rand.Read(raw); err != nil {
					b.Fatal(err)
				}
				resource.Resource().Attributes().PutStr("fixture", base64.StdEncoding.EncodeToString(raw))
				records := resource.ScopeLogs().AppendEmpty().LogRecords()
				for range 270 / resourceCount {
					records.AppendEmpty().Body().SetStr("ok")
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				data, err := (parquetEncoding{}).MarshalLogs(logs)
				if err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(len(data)), "file-B/op")
			}
		})
	}
}
