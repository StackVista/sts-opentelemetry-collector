package internal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/traits"
	topostreamv1 "github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/generated/topostream/topo_stream.v1"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"google.golang.org/protobuf/proto"
)

// Independent overlapping publishers need distinct identities before adoption.
const topologySetPublisher = "demo-observer"
const topologySetMemberPrefix = "urn:otel:topology-set:v1:"

func validateIncrementalID(id string) error {
	if strings.HasPrefix(id, topologySetMemberPrefix) {
		return fmt.Errorf("external identifier prefix %q is reserved for topology-set contributions", topologySetMemberPrefix)
	}
	return nil
}

func topologySetConfig(mapping any) (*settingsproto.OtelStringExpression, *settingsproto.OtelAnyExpression) {
	switch m := mapping.(type) {
	case settingsproto.OtelComponentMapping:
		return m.SetId, m.IterateOver
	case settingsproto.OtelRelationMapping:
		return m.SetId, m.IterateOver
	default:
		return nil, nil
	}
}

func (v *MappingContext[T]) handleTopologySet(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	action Action,
) {
	setExpr, iterateOver := topologySetConfig(any(v.Mapping))
	timestamp := v.effectiveCollectionTimestamp(evalCtx)
	kind := settingsproto.SettingTypeOtelRelationMapping
	if _, ok := any(v.Mapping).(settingsproto.OtelComponentMapping); ok {
		kind = settingsproto.SettingTypeOtelComponentMapping
	}
	data, errs := convertTopologySet(
		v.BaseCtx.Evaluator, v.BaseCtx.Mapper, evalCtx, any(v.Mapping), setExpr, iterateOver, action,
	)
	if len(errs) == 0 {
		data.ExpiryIntervalMs = v.Mapping.GetExpireAfterMs()
		identity := fmt.Sprintf("%d:%s%s", len(data.Publisher), data.Publisher, data.SetId)
		message := MessageWithKey{
			Key: &topostreamv1.TopologyStreamMessageKey{
				Owner:      topostreamv1.TopologyStreamOwner_TOPOLOGY_STREAM_OWNER_OTEL,
				DataSource: v.Mapping.GetIdentifier(),
				ShardId:    stableShardID(identity),
			},
			Message: &topostreamv1.TopologyStreamMessage{
				CollectionTimestamp: timestamp,
				SubmittedTimestamp:  time.Now().UnixMilli(),
				Payload: &topostreamv1.TopologyStreamMessage_TopologyStreamReplaceTopologySetData{
					TopologyStreamReplaceTopologySetData: data,
				},
			},
		}
		switch {
		case timestamp <= 0 || data.ExpiryIntervalMs <= 0:
			errs = []error{fmt.Errorf("topology set requires a positive collection timestamp and expiry")}
		case proto.Size(message.Message) > maxGroupedMessageBytes:
			errs = []error{fmt.Errorf(
				"topology set exceeds the complete-set message size limit of %d bytes", maxGroupedMessageBytes,
			)}
		default:
			*v.BaseCtx.Results = append(*v.BaseCtx.Results, message)
			v.BaseCtx.MetricsRecorder.IncTopologyProduced(
				ctx, int64(len(data.Components)+len(data.Relations)), kind, v.BaseCtx.Signal,
			)
			return
		}
	}
	*v.BaseCtx.Results = append(*v.BaseCtx.Results, *ErrorsToMessageWithKey(&errs, v.Mapping, timestamp))
	v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, kind, v.BaseCtx.Signal)
}

func convertTopologySet(
	evaluator ExpressionEvaluator,
	mapper *Mapper,
	evalCtx *ExpressionEvalContext,
	mapping any,
	setExpr *settingsproto.OtelStringExpression,
	iterateOver *settingsproto.OtelAnyExpression,
	action Action,
) (*topostreamv1.TopologyStreamReplaceTopologySetData, []error) {
	if action != ActionReplace && action != ActionDelete {
		return nil, []error{fmt.Errorf("setId requires REPLACE or DELETE")}
	}
	var variables *[]settingsproto.OtelVariableMapping
	var specificity float64
	switch m := mapping.(type) {
	case settingsproto.OtelComponentMapping:
		variables = m.Vars
		specificity = m.GetSpecificity()
	case settingsproto.OtelRelationMapping:
		variables = m.Vars
	}
	needed := CollectVarReferences(evaluator, *setExpr)
	if needed == nil {
		return nil, []error{fmt.Errorf("setId must be a valid record-level expression")}
	}
	filtered := FilterVarsByName(variables, needed)
	values, errs := EvalVariables(evaluator, evalCtx, &filtered)
	if len(errs) > 0 {
		return nil, errs
	}
	setID, err := evaluator.EvalStringExpression(*setExpr, evalCtx.CloneWithVariables(values))
	if err != nil {
		return nil, []error{fmt.Errorf("setId must resolve at record level, without item: %w", err)}
	}
	if setID == "" {
		return nil, []error{fmt.Errorf("setId must not be empty")}
	}
	data := &topostreamv1.TopologyStreamReplaceTopologySetData{
		Publisher: topologySetPublisher, SetId: setID, Specificity: specificity,
	}
	// DELETE needs only set identity; deleted records need not contain members or output fields.
	if action == ActionDelete {
		return data, nil
	}
	if iterateOver == nil {
		return nil, []error{fmt.Errorf("topology set REPLACE requires iterateOver")}
	}
	contexts, errs := iterateContexts(evaluator, evalCtx, variables, iterateOver)
	if len(errs) > 0 {
		return nil, errs
	}
	seen := make(map[string]struct{})
	for index, itemCtx := range contexts {
		var memberID string
		switch m := mapping.(type) {
		case settingsproto.OtelComponentMapping:
			component, errors := mapper.MapComponent(&m, evaluator, itemCtx)
			if len(errors) > 0 {
				return nil, []error{fmt.Errorf("iterateOver item %d: %v", index, errors)}
			}
			if component.ExternalId == "" || component.Name == "" {
				return nil, []error{fmt.Errorf("iterateOver item %d requires a component identifier and name", index)}
			}
			sort.Strings(component.Tags)
			sort.Strings(component.Identifiers)
			component.ExternalId = topologySetMemberID(data.Publisher, setID, "component", component.ExternalId)
			memberID = component.ExternalId
			data.Components = append(data.Components, component)
		case settingsproto.OtelRelationMapping:
			relation, errors := mapper.MapRelation(&m, evaluator, itemCtx)
			if len(errors) > 0 {
				return nil, []error{fmt.Errorf("iterateOver item %d: %v", index, errors)}
			}
			if relation.SourceIdentifier == "" || relation.TargetIdentifier == "" {
				return nil, []error{fmt.Errorf("iterateOver item %d requires relation endpoints", index)}
			}
			id, err := fanOutRelationID(relation)
			if err != nil {
				return nil, []error{err}
			}
			sort.Strings(relation.Tags)
			relation.ExternalId = topologySetMemberID(data.Publisher, setID, "relation", id)
			memberID = relation.ExternalId
			data.Relations = append(data.Relations, relation)
		}
		if _, exists := seen[memberID]; exists {
			return nil, []error{fmt.Errorf("iterateOver item %d duplicates a topology set member", index)}
		}
		seen[memberID] = struct{}{}
	}
	return data, nil
}

func topologySetMemberID(publisher, setID, kind, id string) string {
	encoded := fmt.Sprintf("%d:%s%d:%s%d:%s%s", len(publisher), publisher, len(setID), setID, len(kind), kind, id)
	digest := sha256.Sum256([]byte(encoded))
	return topologySetMemberPrefix + hex.EncodeToString(digest[:])
}

func iterateContexts(
	evaluator ExpressionEvaluator,
	evalCtx *ExpressionEvalContext,
	variables *[]settingsproto.OtelVariableMapping,
	expression *settingsproto.OtelAnyExpression,
) ([]*ExpressionEvalContext, []error) {
	if expression == nil {
		values, errs := EvalVariables(evaluator, evalCtx, variables)
		if len(errs) > 0 {
			return nil, errs
		}
		return []*ExpressionEvalContext{evalCtx.CloneWithVariables(values)}, nil
	}
	ast, err := evaluator.GetAnyExpressionAST(*expression)
	if err != nil || ast == nil || ast.CheckedAST == nil {
		return nil, []error{fmt.Errorf("iterateOver must be a valid record-level expression")}
	}
	walker := NewExpressionAstWalker()
	walker.Walk(ast.CheckedAST.NativeRep().Expr())
	filtered := FilterVarsByName(variables, walker.GetVarReferences())
	values, errs := EvalVariables(evaluator, evalCtx, &filtered)
	if len(errs) > 0 {
		return nil, errs
	}
	record := evalCtx.CloneWithVariables(values)
	collection, err := evaluator.EvalAnyExpression(*expression, record)
	if err != nil {
		return nil, []error{fmt.Errorf("iterateOver: %w", err)}
	}
	list, ok := types.DefaultTypeAdapter.NativeToValue(collection).(traits.Lister)
	if !ok {
		return nil, []error{fmt.Errorf("iterateOver must evaluate to a list")}
	}
	size, ok := list.Size().(types.Int)
	if !ok || size > maxRelationFanOut {
		return nil, []error{fmt.Errorf("iterateOver exceeds the limit of %d elements per record", maxRelationFanOut)}
	}
	if size == 0 {
		return nil, nil
	}
	values, errs = EvalVariables(evaluator, evalCtx, variables)
	if len(errs) > 0 {
		return nil, errs
	}
	record = evalCtx.CloneWithVariables(values)
	contexts := make([]*ExpressionEvalContext, 0, int(size))
	for it := list.Iterator(); it.HasNext() == types.True; {
		item := record.CloneWithVariables(values)
		item.Item = it.Next()
		contexts = append(contexts, item)
	}
	return contexts, nil
}
