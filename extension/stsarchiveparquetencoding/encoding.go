package stsarchiveparquetencoding

import (
	"slices"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/plog"
)

var _ plog.Marshaler = parquetEncoding{}

type parquetEncoding struct {
	component.StartFunc
	component.ShutdownFunc
}

func (parquetEncoding) MarshalLogs(logs plog.Logs) ([]byte, error) {
	rows, err := projectRows(logs, uuid.NewString(), time.Now().UTC().UnixNano())
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return encodeRows(rows)
}

func projectRows(logs plog.Logs, batchID string, ingested int64) ([]archiveRow, error) {
	var rows []archiveRow
	for _, resource := range logs.ResourceLogs().All() {
		base := archiveRow{SchemaVersion: schemaVersion, PolicyVersion: policyVersion, BatchID: batchID, IngestedAt: ingested}
		resourceReady := false
		for _, scope := range resource.ScopeLogs().All() {
			var scopeRow archiveRow
			scopeReady := false
			scopeName := scope.Scope().Name()
			if scopeName != observerScope {
				rows = slices.Grow(rows, scope.LogRecords().Len())
			}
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
				ordinal := len(rows)
				rows = append(rows, scopeRow)
				if err := rows[ordinal].setRecord(record, int64(ordinal)); err != nil {
					return nil, err
				}
			}
		}
	}
	return rows, nil
}
