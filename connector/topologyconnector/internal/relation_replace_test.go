//nolint:testpackage
package internal

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	topostreamv1 "github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/generated/topostream/topo_stream.v1"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap/zaptest"
	"google.golang.org/protobuf/proto"
)

func replacementMapping(t *testing.T) settingsproto.OtelRelationMapping {
	t.Helper()
	var mapping settingsproto.OtelRelationMapping
	require.NoError(t, json.Unmarshal([]byte(`{
      "id":"replace", "identifier":"urn:mapping:replace", "expireAfterMs":60000,
      "input":{"signal":["LOGS"],"resource":{"scope":{"log":{
        "condition":{"expression":"log.eventName in ['entity.state','entity.delete']"},
        "action":{"expression":"'REPLACE'"}
      }}}},
      "iterateOver":{"expression":"log.eventName == 'entity.delete' ? [] : log.attributes['entity.relationships']"},
      "output":{
        "sourceId":{"expression":"log.attributes['entity.id']['id']"},
        "targetId":{"expression":"item['target']"},
        "typeName":{"expression":"item['type']"},
        "dependencyType":{"expression":"'CONNECTION'"}
      }
    }`), &mapping))
	return mapping
}

func runReplacement(
	t *testing.T,
	mapping settingsproto.OtelRelationMapping,
	event string,
	source string,
	items any,
	timestamp int64,
) []MessageWithKey {
	t.Helper()
	cache := makeMeteredCacheSettings(100, time.Minute)
	evaluator, err := NewCELEvaluator(context.Background(), cache)
	require.NoError(t, err)
	logs := plog.NewLogs()
	record := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	record.SetEventName(event)
	record.SetTimestamp(pcommon.NewTimestampFromTime(time.UnixMilli(timestamp)))
	attributes := map[string]any{"entity.id": map[string]any{"id": source}}
	if items != nil {
		attributes["entity.relationships"] = items
	}
	require.NoError(t, record.Attributes().FromRaw(attributes))
	return ConvertLogToTopologyStreamMessage(context.Background(), zaptest.NewLogger(t), evaluator,
		NewNoopDeduplicator(), NewMapper(context.Background(), cache, cache), logs, nil,
		[]settingsproto.OtelRelationMapping{mapping}, timestamp, &noopMetrics{})
}

func TestRelationReplacementLogPipeline(t *testing.T) {
	mapping := replacementMapping(t)
	relationship := func(target string) any {
		return map[string]any{"target": target, "type": "calls"}
	}
	var shard string
	var firstID string
	for _, tc := range []struct {
		name  string
		event string
		items any
		count int
		at    int64
	}{
		{"initial", "entity.state", []any{relationship("urn:b"), relationship("urn:c")}, 2, 100},
		{"updated", "entity.state", []any{relationship("urn:b")}, 1, 200},
		{"empty", "entity.state", []any{}, 0, 300},
		{"recreated", "entity.state", []any{relationship("urn:b"), relationship("urn:c")}, 2, 400},
		{"deleted", "entity.delete", nil, 0, 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			results := runReplacement(t, mapping, tc.event, "urn:a", tc.items, tc.at)
			require.Len(t, results, 1)
			data := results[0].Message.GetTopologyStreamReplaceRelationsData()
			require.NotNil(t, data)
			require.Equal(t, "demo-observer", data.Publisher)
			require.Equal(t, "urn:a", data.SourceIdentifier)
			require.Equal(t, tc.at, results[0].Message.CollectionTimestamp)
			require.Len(t, data.Relations, tc.count)
			require.EqualValues(t, 60000, data.ExpiryIntervalMs)
			if shard == "" {
				shard = results[0].Key.ShardId
			}
			require.Equal(t, shard, results[0].Key.ShardId)
			if tc.count > 0 {
				if firstID == "" {
					firstID = data.Relations[0].ExternalId
				}
				require.Equal(t, firstID, data.Relations[0].ExternalId)
			}
			wire, err := proto.Marshal(results[0].Message)
			require.NoError(t, err)
			decoded := &topostreamv1.TopologyStreamMessage{}
			require.NoError(t, proto.Unmarshal(wire, decoded))
			require.True(t, proto.Equal(results[0].Message, decoded))
			if dir := os.Getenv("ENTITY_REPLACE_WIRE_FIXTURE_DIR"); dir != "" {
				writeReplacementFixture(t, dir, tc.name, wire)
			}
		})
	}
}

//nolint:gosec // The interoperability runner explicitly supplies the fixture directory.
func writeReplacementFixture(t *testing.T, dir, name string, wire []byte) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, name+".pb"), wire, 0o600))
}

func TestRelationReplacementRejectsIncompleteSets(t *testing.T) {
	valid := map[string]any{"target": "urn:b", "type": "calls"}
	for _, tc := range []struct {
		name   string
		source string
		items  any
	}{
		{"missing collection", "urn:a", nil},
		{"not a list", "urn:a", "invalid"},
		{"one invalid member", "urn:a", []any{valid, map[string]any{"target": "urn:c"}}},
		{"empty source", "", []any{}},
		{"oversized message", "urn:a", []any{map[string]any{"target": strings.Repeat("x", maxGroupedMessageBytes), "type": "calls"}}},
		{"too many members", "urn:a", make([]any, maxRelationFanOut+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			results := runReplacement(t, replacementMapping(t), "entity.state", tc.source, tc.items, 100)
			require.Len(t, results, 1)
			require.Nil(t, results[0].Message.GetTopologyStreamReplaceRelationsData())
			require.NotEmpty(t, results[0].Message.GetTopologyStreamRepeatElementsData().Errors)
		})
	}
}

func TestRelationReplacementEmptySetSkipsItemExpressions(t *testing.T) {
	mapping := replacementMapping(t)
	vars := []settingsproto.OtelVariableMapping{{Name: "target", Value: anyExpr("log.attributes['missing']")}}
	mapping.Vars = &vars
	mapping.Output.TargetId = strExpr("vars.target")
	results := runReplacement(t, mapping, "entity.delete", "urn:a", nil, 100)
	require.Len(t, results, 1)
	require.NotNil(t, results[0].Message.GetTopologyStreamReplaceRelationsData())
	require.Empty(t, results[0].Message.GetTopologyStreamReplaceRelationsData().Relations)
}

func TestRelationReplacementRequiresRecordLevelSourceAndIteration(t *testing.T) {
	for _, tc := range []string{"item source", "missing iteration"} {
		t.Run(tc, func(t *testing.T) {
			mapping := replacementMapping(t)
			if tc == "item source" {
				mapping.Output.SourceId = strExpr("item['source']")
			} else {
				mapping.IterateOver = nil
			}
			results := runReplacement(t, mapping, "entity.delete", "urn:a", nil, 100)
			require.Len(t, results, 1)
			require.NotEmpty(t, results[0].Message.GetTopologyStreamRepeatElementsData().Errors)
		})
	}
}
