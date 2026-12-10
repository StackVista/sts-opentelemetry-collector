//nolint:testpackage
package internal

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/entityidentity"
	topostreamv1 "github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/generated/topostream/topo_stream.v1"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap/zaptest"
)

func TestRelationIterationFromSettingsThroughLogPipeline(t *testing.T) {
	const settings = `{
      "id": "entity-relations", "identifier": "urn:otel-mapping:entity-relations", "expireAfterMs": 60000,
      "input": {"signal": ["LOGS"], "resource": {"scope": {"log": {
        "condition": {"expression": "log.eventName == 'entity.state'"},
        "action": {"expression": "'CREATE'"}
      }}}},
      "vars": [{"name": "source", "value": {"expression": "entityIdentifier(log.attributes['entity.type'], log.attributes['entity.id'])"}}],
      "iterateOver": {"expression": "log.attributes['entity.relationships']"},
      "output": {
        "sourceId": {"expression": "vars.source"},
        "targetId": {"expression": "entityIdentifier(item['entity.type'], item['entity.id'])"},
        "typeName": {"expression": "item['relationship.type']"},
        "dependencyType": {"expression": "'CONNECTION'"}
      }
    }`
	var mapping settingsproto.OtelRelationMapping
	require.NoError(t, json.Unmarshal([]byte(settings), &mapping))
	require.NotNil(t, mapping.IterateOver)
	ctx := context.Background()
	cache := makeMeteredCacheSettings(100, time.Minute)
	evaluator, err := NewCELEvaluator(ctx, cache)
	require.NoError(t, err)
	mapper := NewMapper(ctx, cache, cache)
	source, err := entityidentity.Identifier("service", map[string]any{"service.name": "checkout"})
	require.NoError(t, err)
	relationship := func(name string) any {
		return map[string]any{
			"entity.type": "service", "entity.id": map[string]any{"service.name": name}, "relationship.type": "calls",
		}
	}
	for _, tc := range []struct {
		name    string
		items   []any
		targets []string
		legacy  bool
	}{
		{name: "two relations", items: []any{relationship("payments"), relationship("inventory")}, targets: []string{"payments", "inventory"}},
		{name: "one relation", items: []any{relationship("payments")}, targets: []string{"payments"}},
		{name: "empty", items: []any{}},
		{name: "duplicate", items: []any{relationship("payments"), relationship("payments")}, targets: []string{"payments"}},
		{name: "legacy mapping", items: []any{}, legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := mapping
			if tc.legacy {
				current.IterateOver = nil
				current.Output.TargetId = strExpr("'urn:target:legacy'")
				current.Output.TypeName = strExpr("'calls'")
			}
			logs := plog.NewLogs()
			record := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			record.SetEventName("entity.state")
			require.NoError(t, record.Attributes().FromRaw(map[string]any{
				"entity.type": "service", "entity.id": map[string]any{"service.name": "checkout"},
				"entity.relationships": tc.items,
			}))
			results := ConvertLogToTopologyStreamMessage(ctx, zaptest.NewLogger(t), evaluator,
				NewNoopDeduplicator(), mapper, logs, nil, []settingsproto.OtelRelationMapping{current}, 1000, &noopMetrics{})
			var relations []*topostreamv1.TopologyStreamRelation
			for _, result := range results {
				data := result.Message.GetTopologyStreamRepeatElementsData()
				require.NotNil(t, data)
				require.Empty(t, data.Errors)
				relations = append(relations, data.Relations...)
			}
			if tc.legacy {
				require.Len(t, relations, 1)
				require.Equal(t, source+"-urn:target:legacy", relations[0].ExternalId)
				return
			}
			require.Len(t, relations, len(tc.targets))
			var actualTargets []string
			var expectedTargets []string
			for _, relation := range relations {
				require.Equal(t, source, relation.SourceIdentifier)
				require.Equal(t, "calls", relation.TypeName)
				require.Contains(t, relation.ExternalId, "urn:otel:relation:v1:")
				actualTargets = append(actualTargets, relation.TargetIdentifier)
			}
			for _, target := range tc.targets {
				identifier, err := entityidentity.Identifier("service", map[string]any{"service.name": target})
				require.NoError(t, err)
				expectedTargets = append(expectedTargets, identifier)
			}
			require.ElementsMatch(t, expectedTargets, actualTargets)
		})
	}
}
