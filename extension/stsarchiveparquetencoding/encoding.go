package stsarchiveparquetencoding

import (
	"bytes"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/snappy"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/plog"
)

var _ plog.Marshaler = parquetEncoding{}

type parquetEncoding struct {
	component.StartFunc
	component.ShutdownFunc
}

func (parquetEncoding) MarshalLogs(logs plog.Logs) ([]byte, error) {
	return marshalLogs(logs, uuid.NewString(), time.Now().UTC().UnixNano())
}

const archiveChunkSize = 512

func marshalLogs(logs plog.Logs, batchID string, ingested int64) ([]byte, error) {
	count := logs.LogRecordCount()
	if count == 0 {
		return nil, nil
	}
	var output bytes.Buffer
	var writer *parquet.GenericWriter[archiveRow]
	var rows []archiveRow
	var ordinal int64
	writeChunk := func() error {
		if writer == nil {
			writer = parquet.NewGenericWriter[archiveRow](&output, resourceStringSchema(logs, count), parquet.PageBufferSize(16<<10), parquet.Compression(&snappy.Codec{}))
		}
		if _, err := writer.Write(rows); err != nil {
			return errors.New("cannot encode archive Parquet")
		}
		clear(rows)
		rows = rows[:0]
		return nil
	}
	for _, resource := range logs.ResourceLogs().All() {
		base := archiveRow{SchemaVersion: schemaVersion, PolicyVersion: policyVersion, BatchID: batchID, IngestedAt: ingested}
		resourceReady := false
		for _, scope := range resource.ScopeLogs().All() {
			var scopeRow archiveRow
			scopeReady := false
			scopeName := scope.Scope().Name()
			for _, record := range scope.LogRecords().All() {
				if isObserverTopology(scopeName, record) {
					continue
				}
				if !resourceReady {
					if err := base.setResource(resource); err != nil {
						return nil, err
					}
					resourceReady = true
				}
				if !scopeReady {
					scopeRow = base
					if err := scopeRow.setScope(scope); err != nil {
						return nil, err
					}
					scopeReady = true
				}
				if rows == nil {
					rows = make([]archiveRow, 0, min(count, archiveChunkSize))
				}
				rows = append(rows, scopeRow)
				if err := rows[len(rows)-1].setRecord(record, ordinal); err != nil {
					return nil, err
				}
				ordinal++
				if len(rows) == cap(rows) {
					if err := writeChunk(); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	if ordinal == 0 {
		return nil, nil
	}
	if len(rows) > 0 {
		if err := writeChunk(); err != nil {
			return nil, err
		}
	}
	if err := writer.Close(); err != nil {
		return nil, errors.New("cannot encode archive Parquet")
	}
	file, err := parquet.OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()))
	if err != nil || file.NumRows() != ordinal {
		return nil, errors.New("archive Parquet verification failed")
	}
	return output.Bytes(), nil
}
