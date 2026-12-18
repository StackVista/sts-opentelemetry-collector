//nolint:testpackage
package internal

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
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

func runTopologySet(t *testing.T, component bool, deleting bool, setID string, items any, at int64, configure ...func(*settingsproto.OtelComponentMapping, *settingsproto.OtelRelationMapping)) []MessageWithKey {
	t.Helper()
	cache := makeMeteredCacheSettings(100, time.Minute)
	evaluator, err := NewCELEvaluator(context.Background(), cache)
	require.NoError(t, err)
	logs := plog.NewLogs()
	record := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	record.SetEventName("state")
	if deleting {
		record.SetEventName("delete")
	}
	record.SetTimestamp(pcommon.NewTimestampFromTime(time.UnixMilli(at)))
	attributes := map[string]any{"set": setID}
	if items != nil {
		attributes["members"] = items
	}
	require.NoError(t, record.Attributes().FromRaw(attributes))
	mappingJSON := `{
  "id":"mapping", "identifier":"urn:mapping:topology", "expireAfterMs":60000,
  "input":{"signal":["LOGS"],"resource":{"scope":{"log":{"action":{"expression":"log.eventName == 'delete' ? 'DELETE' : 'REPLACE'"}}}}},
  "setId":{"expression":"log.attributes['set']"},
  "iterateOver":{"expression":"log.attributes['members']"},
  "vars":[{"name":"unusedByDelete","value":{"expression":"log.attributes['members']"}}],
  "rank":{"specificity":100},
  "output":`
	if component {
		mappingJSON += `{"identifier":{"expression":"item['id']"},"name":{"expression":"item['name']"},"typeName":{"expression":"'demo.service'"}}}`
	} else {
		mappingJSON += `{"sourceId":{"expression":"item['source']"},"targetId":{"expression":"item['target']"},"typeName":{"expression":"item['type']"},"dependencyType":{"expression":"'CONNECTION'"}}}`
	}
	var components []settingsproto.OtelComponentMapping
	var relations []settingsproto.OtelRelationMapping
	if component {
		var mapping settingsproto.OtelComponentMapping
		require.NoError(t, json.Unmarshal([]byte(mappingJSON), &mapping))
		for _, apply := range configure {
			apply(&mapping, nil)
		}
		components = append(components, mapping)
	} else {
		var mapping settingsproto.OtelRelationMapping
		require.NoError(t, json.Unmarshal([]byte(mappingJSON), &mapping))
		for _, apply := range configure {
			apply(nil, &mapping)
		}
		relations = append(relations, mapping)
	}
	return ConvertLogToTopologyStreamMessage(context.Background(), zaptest.NewLogger(t), evaluator,
		NewNoopDeduplicator(), NewMapper(context.Background(), cache, cache), logs, components, relations, at, &noopMetrics{})
}

func TestTopologySetsLogPipeline(t *testing.T) {
	for _, component := range []bool{false, true} {
		name := "relations"
		items := []any{map[string]any{"source": "urn:a", "target": "urn:b", "type": "calls"}, map[string]any{"source": "urn:c", "target": "urn:d", "type": "calls"}}
		if component {
			name = "components"
			items = []any{map[string]any{"id": "urn:a", "name": "A"}, map[string]any{"id": "urn:b", "name": "B"}}
		}
		t.Run(name, func(t *testing.T) {
			var shard string
			var initialID string
			for _, tc := range []struct {
				name     string
				deleting bool
				items    any
				count    int
				at       int64
			}{
				{"initial", false, items, 2, 100}, {"updated", false, items[:1], 1, 200}, {"empty", false, []any{}, 0, 300},
				{"recreated", false, items, 2, 400}, {"deleted", true, nil, 0, 500},
			} {
				messages := runTopologySet(t, component, tc.deleting, "set-a", tc.items, tc.at)
				require.Len(t, messages, 1)
				data := messages[0].Message.GetTopologyStreamReplaceTopologySetData()
				require.NotNil(t, data)
				require.Equal(t, "set-a", data.SetId)
				if component {
					require.Equal(t, 100.0, data.Specificity)
				}
				require.Len(t, appendMembers(data), tc.count)
				if shard == "" {
					shard = messages[0].Key.ShardId
				}
				require.Equal(t, shard, messages[0].Key.ShardId)
				if tc.count > 0 {
					id := appendMembers(data)[0]
					if initialID == "" {
						initialID = id
					}
					require.Equal(t, initialID, id)
					if component {
						require.Equal(t, []string{"urn:a"}, data.Components[0].Identifiers)
						require.Equal(t, 100.0, data.Specificity)
					}
				}
				if dir := os.Getenv("ENTITY_TOPOLOGY_SET_WIRE_FIXTURE_DIR"); dir != "" {
					wire, err := proto.Marshal(messages[0].Message)
					require.NoError(t, err)
					writeTopologySetFixture(t, dir, name+"-"+tc.name, wire)
				}
			}
			other := runTopologySet(t, component, false, "set-b", items, 600)[0]
			require.NotEqual(t, initialID, appendMembers(other.Message.GetTopologyStreamReplaceTopologySetData())[0])
			require.NotEqual(t, shard, other.Key.ShardId)
		})
	}
}

func appendMembers(data *topostreamv1.TopologyStreamReplaceTopologySetData) []string {
	ids := make([]string, 0, len(data.Components)+len(data.Relations))
	for _, c := range data.Components {
		ids = append(ids, c.ExternalId)
	}
	for _, r := range data.Relations {
		ids = append(ids, r.ExternalId)
	}
	return ids
}

func TestTopologySetRejectsPartialAndDuplicateMembership(t *testing.T) {
	for _, component := range []bool{false, true} {
		item := map[string]any{"source": "urn:a", "target": "urn:b", "type": "calls", "id": "urn:a", "name": "A"}
		for _, items := range []any{[]any{item, map[string]any{}}, []any{item, item}, "invalid", make([]any, maxRelationFanOut+1)} {
			result := runTopologySet(t, component, false, "set", items, 100)
			require.Len(t, result, 1)
			require.Nil(t, result[0].Message.GetTopologyStreamReplaceTopologySetData())
			require.NotEmpty(t, result[0].Message.GetTopologyStreamRepeatElementsData().Errors)
		}
	}
}

func TestTopologySetIdentityMustResolveWithoutItem(t *testing.T) {
	evaluator, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, time.Minute))
	require.NoError(t, err)
	for _, expr := range []string{"item['id']", "''"} {
		_, errs := convertTopologySet(evaluator, &Mapper{}, &ExpressionEvalContext{Resource: NewResource(nil), Log: NewLog("state", nil, nil)}, settingsproto.OtelRelationMapping{}, ptr(strExpr(expr)), nil, ActionDelete)
		require.NotEmpty(t, errs)
	}
}

func TestIncrementalFanOutDeleteUsesCreateIdentity(t *testing.T) {
	for _, component := range []bool{false, true} {
		configure := func(c *settingsproto.OtelComponentMapping, r *settingsproto.OtelRelationMapping) {
			action := ptr(strExpr("log.eventName == 'delete' ? 'DELETE' : 'CREATE'"))
			if c != nil {
				c.SetId = nil
				c.Input.Resource.Scope.Log.Action = action
			}
			if r != nil {
				r.SetId = nil
				r.Input.Resource.Scope.Log.Action = action
				r.Output.DependencyType = strExpr("item['dependency']")
			}
		}
		initial := []any{map[string]any{"id": "urn:a", "name": "A", "source": "urn:a", "target": "urn:b", "type": "calls", "dependency": "CONNECTION"}}
		identities := []any{map[string]any{"id": "urn:a", "source": "urn:a", "target": "urn:b", "type": "calls"}}
		created := runTopologySet(t, component, false, "unused", initial, 100, configure)
		removed := runTopologySet(t, component, true, "unused", identities, 200, configure)
		require.Len(t, created, 1)
		require.Len(t, removed, 1)
		require.Equal(t, created[0].Key, removed[0].Key)
		before := created[0].Message.GetTopologyStreamRepeatElementsData()
		after := removed[0].Message.GetTopologyStreamRepeatElementsData()
		require.Empty(t, after.Errors)
		if component {
			require.Equal(t, []string{before.Components[0].ExternalId}, after.DeleteComponentExternalIds)
		} else {
			require.Equal(t, []string{before.Relations[0].ExternalId}, after.DeleteRelationExternalIds)
		}
	}
}

func TestEmptyTopologySetDoesNotEvaluateOutputVariables(t *testing.T) {
	configure := func(c *settingsproto.OtelComponentMapping, r *settingsproto.OtelRelationMapping) {
		variables := []settingsproto.OtelVariableMapping{{Name: "detail", Value: anyExpr("log.attributes['missingOutput']")}}
		if c != nil {
			c.Vars = &variables
			c.Output.Name = strExpr("vars.detail")
		}
		if r != nil {
			r.Vars = &variables
			r.Output.TypeName = strExpr("vars.detail")
		}
	}
	for _, component := range []bool{false, true} {
		result := runTopologySet(t, component, false, "set", []any{}, 100, configure)
		require.Len(t, result, 1)
		data := result[0].Message.GetTopologyStreamReplaceTopologySetData()
		require.NotNil(t, data)
		require.Empty(t, appendMembers(data))
	}
}

//nolint:gosec // The interoperability runner explicitly supplies the fixture directory.
func writeTopologySetFixture(t *testing.T, dir, name string, wire []byte) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, name+".pb"), wire, 0o600))
}

func TestReplaceRequiresExplicitSetIdentity(t *testing.T) {
	for _, component := range []bool{false, true} {
		result := runTopologySet(t, component, false, "set", []any{}, 100,
			func(c *settingsproto.OtelComponentMapping, r *settingsproto.OtelRelationMapping) {
				if c != nil {
					c.SetId = nil
				}
				if r != nil {
					r.SetId = nil
				}
			})
		require.Len(t, result, 1)
		require.Nil(t, result[0].Message.GetTopologyStreamReplaceTopologySetData())
		require.Contains(t, result[0].Message.GetTopologyStreamRepeatElementsData().Errors[0].Message, "REPLACE requires setId")
	}
}

func TestIncrementalMappingCannotUseTopologySetContributionIDs(t *testing.T) {
	for _, component := range []bool{false, true} {
		for _, iterating := range []bool{false, true} {
			if !component && iterating {
				continue
			} // Iterated relations use a separate hashed namespace.
			for _, deleting := range []bool{false, true} {
				item := map[string]any{"id": topologySetMemberPrefix + "forged", "name": "Forged", "source": topologySetMemberPrefix + "forged", "target": "target", "type": "calls"}
				result := runTopologySet(t, component, deleting, "set", []any{item}, 100,
					func(c *settingsproto.OtelComponentMapping, r *settingsproto.OtelRelationMapping) {
						action := ptr(strExpr("log.eventName == 'delete' ? 'DELETE' : 'CREATE'"))
						if c != nil {
							c.SetId = nil
							c.Input.Resource.Scope.Log.Action = action
							if !iterating {
								c.IterateOver = nil
								c.Output.Identifier = strExpr("log.attributes['members'][0]['id']")
								c.Output.Name = strExpr("'Forged'")
							}
						}
						if r != nil {
							r.SetId = nil
							r.IterateOver = nil
							r.Input.Resource.Scope.Log.Action = action
							r.Output.SourceId = strExpr("log.attributes['members'][0]['source']")
							r.Output.TargetId = strExpr("'target'")
							r.Output.TypeName = strExpr("'calls'")
						}
					})
				require.Len(t, result, 1)
				payload := result[0].Message.GetTopologyStreamRepeatElementsData()
				require.NotEmpty(t, payload.Errors)
				require.Contains(t, payload.Errors[0].Message, "reserved for topology-set")
				require.Empty(t, payload.Components)
				require.Empty(t, payload.Relations)
				require.Empty(t, payload.DeleteComponentExternalIds)
				require.Empty(t, payload.DeleteRelationExternalIds)
			}
		}
	}
}
