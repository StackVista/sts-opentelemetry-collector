//nolint:testpackage
package internal

import (
	"testing"
	"time"

	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/types"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
)

func TestPipeline_DeduplicationLifecycle(t *testing.T) {
	for _, relation := range []bool{false, true} {
		name := "component"
		if relation {
			name = "relation"
		}
		for _, scenario := range []string{"apply each change", "recreate after deletion"} {
			t.Run(name+"/"+scenario, func(t *testing.T) {
				ctx := t.Context()
				eval, err := NewCELEvaluator(ctx, makeMeteredCacheSettings(100, time.Minute))
				require.NoError(t, err)
				mapper := NewMapper(ctx, makeMeteredCacheSettings(100, time.Minute), makeMeteredCacheSettings(100, time.Minute))
				ref := &types.ExpressionRefSummary{
					Log: types.EntityRefSummary{AllAttributes: true, FieldKeys: []string{"eventName"}},
				}
				dedup := newDedup(t, 0.5, map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary{
					settingsproto.LOGS: {"mapping": ref},
				})
				input := settingsproto.OtelInput{
					Signal: settingsproto.OtelInputSignalList{settingsproto.LOGS},
					Resource: settingsproto.OtelInputResource{Scope: &settingsproto.OtelInputScope{
						Log: &settingsproto.OtelInputLog{
							Action: ptr(strExpr("log.eventName == 'delete' ? 'DELETE' : 'CREATE'")),
						},
					}},
				}
				vars := &[]settingsproto.OtelVariableMapping{
					{Name: "id", Value: settingsproto.OtelAnyExpression{Expression: "log.attributes['id']"}},
				}
				var components []settingsproto.OtelComponentMapping
				var relations []settingsproto.OtelRelationMapping
				if relation {
					relations = []settingsproto.OtelRelationMapping{{
						Identifier: "mapping", ExpireAfterMs: 60000, Input: input, Vars: vars,
						Output: settingsproto.OtelRelationMappingOutput{
							SourceId: strExpr("vars.id"), TargetId: strExpr("'target'"),
							TypeName:       strExpr("log.attributes['phase']"),
							DependencyType: strExpr("'CONNECTION'"),
						},
					}}
				} else {
					components = []settingsproto.OtelComponentMapping{{
						Identifier: "mapping", ExpireAfterMs: 60000, Input: input, Vars: vars,
						Output: settingsproto.OtelComponentMappingOutput{
							Identifier: strExpr("vars.id"), Name: strExpr("vars.id"),
							TypeName: strExpr("'test'"),
							Required: &settingsproto.OtelComponentMappingFieldMapping{
								Status: ptr(settingsproto.OtelAnyExpression{Expression: "{'readiness': log.attributes['phase']}"}),
							},
						},
					}}
				}
				send := func(id, phase, event string, expected int) {
					t.Helper()
					logs := plog.NewLogs()
					record := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
					record.SetEventName(event)
					record.Attributes().PutStr("id", id)
					if phase != "" {
						record.Attributes().PutStr("phase", phase)
					}
					result := ConvertLogToTopologyStreamMessage(ctx, zap.NewNop(), eval, dedup, mapper,
						logs, components, relations, time.Now().UnixMilli(), &noopMetrics{})
					require.Len(t, result, expected, "%s %s %s", id, phase, event)
					if expected == 0 {
						return
					}
					data := result[0].Message.GetTopologyStreamRepeatElementsData()
					require.NotNil(t, data)
					switch {
					case event == "delete":
						if relation {
							require.Equal(t, []string{id + "-target"}, data.DeleteRelationExternalIds)
						} else {
							require.Equal(t, []string{id}, data.DeleteComponentExternalIds)
						}
					case relation:
						require.Len(t, data.Relations, 1)
						require.Equal(t, phase, data.Relations[0].TypeName)
					default:
						require.Len(t, data.Components, 1)
						require.Equal(t, id, data.Components[0].Name)
						require.Equal(t, phase, data.Components[0].StatusData.AsMap()["readiness"])
					}
				}
				send("alpha", "ready", "state", 1)
				send("alpha", "ready", "state", 0)
				send("beta", "ready", "state", 1)
				if scenario == "apply each change" {
					send("alpha", "unready", "state", 1)
					send("alpha", "unready", "state", 0)
				} else {
					send("alpha", "", "delete", 1)
				}
				send("alpha", "ready", "state", 1)
				send("alpha", "ready", "state", 0)
				send("beta", "ready", "state", 0)
			})
		}
	}
}
