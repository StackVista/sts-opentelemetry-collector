package internal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/traits"
	topostreamv1 "github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/generated/topostream/topo_stream.v1"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"google.golang.org/protobuf/proto"
)

// Independent, overlapping publishers require distinct identities before adoption.
const relationSetPublisher = "demo-observer"

func (v *MappingContext[T]) handleRelationReplace(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	mapping settingsproto.OtelRelationMapping,
) {
	timestamp := v.effectiveCollectionTimestamp(evalCtx)
	source, relations, errs := convertReplacement(v.BaseCtx.Evaluator, v.BaseCtx.Mapper, evalCtx, &mapping)
	if len(errs) == 0 {
		key := fmt.Sprintf("%d:%s%s", len(relationSetPublisher), relationSetPublisher, source)
		message := MessageWithKey{
			Key: &topostreamv1.TopologyStreamMessageKey{
				Owner:      topostreamv1.TopologyStreamOwner_TOPOLOGY_STREAM_OWNER_OTEL,
				DataSource: mapping.GetIdentifier(),
				ShardId:    stableShardID(key),
			},
			Message: &topostreamv1.TopologyStreamMessage{
				CollectionTimestamp: timestamp,
				SubmittedTimestamp:  time.Now().UnixMilli(),
				Payload: &topostreamv1.TopologyStreamMessage_TopologyStreamReplaceRelationsData{
					TopologyStreamReplaceRelationsData: &topostreamv1.TopologyStreamReplaceRelationsData{
						Publisher:        relationSetPublisher,
						SourceIdentifier: source,
						ExpiryIntervalMs: mapping.GetExpireAfterMs(),
						Relations:        relations,
					},
				},
			},
		}
		switch {
		case proto.Size(message.Message) > maxGroupedMessageBytes:
			errs = []error{fmt.Errorf("REPLACE exceeds the complete-set message size limit of %d bytes", maxGroupedMessageBytes)}
		case timestamp <= 0 || mapping.GetExpireAfterMs() <= 0:
			errs = []error{fmt.Errorf("REPLACE requires a positive collection timestamp and expiry")}
		default:
			// A replacement, including an empty set, must bypass the CREATE content cache.
			*v.BaseCtx.Results = append(*v.BaseCtx.Results, message)
			v.BaseCtx.MetricsRecorder.IncTopologyProduced(
				ctx, int64(len(relations)), settingsproto.SettingTypeOtelRelationMapping, v.BaseCtx.Signal,
			)
			return
		}
	}
	*v.BaseCtx.Results = append(*v.BaseCtx.Results, *ErrorsToMessageWithKey(&errs, mapping, timestamp))
	v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, settingsproto.SettingTypeOtelRelationMapping, v.BaseCtx.Signal)
}

func convertReplacement(
	evaluator ExpressionEvaluator,
	mapper *Mapper,
	evalCtx *ExpressionEvalContext,
	mapping *settingsproto.OtelRelationMapping,
) (string, []*topostreamv1.TopologyStreamRelation, []error) {
	if mapping.IterateOver == nil {
		return "", nil, []error{fmt.Errorf("REPLACE requires iterateOver")}
	}
	// Resolve the source independently of items, including for an empty collection.
	needed := CollectVarReferences(evaluator, mapping.Output.SourceId)
	ast, err := evaluator.GetAnyExpressionAST(*mapping.IterateOver)
	if err != nil {
		return "", nil, []error{fmt.Errorf("REPLACE iterateOver: %w", err)}
	}
	if ast == nil || ast.CheckedAST == nil || needed == nil {
		return "", nil, []error{fmt.Errorf("REPLACE requires valid sourceId and iterateOver expressions")}
	}
	walker := NewExpressionAstWalker()
	walker.Walk(ast.CheckedAST.NativeRep().Expr())
	for name := range walker.GetVarReferences() {
		needed[name] = struct{}{}
	}
	variables := FilterVarsByName(mapping.Vars, needed)
	values, errs := EvalVariables(evaluator, evalCtx, &variables)
	if len(errs) != 0 {
		return "", nil, errs
	}
	source, err := evaluator.EvalStringExpression(mapping.Output.SourceId, evalCtx.CloneWithVariables(values))
	if err != nil {
		return "", nil, []error{fmt.Errorf("REPLACE sourceId must resolve at record level: %w", err)}
	}
	if source == "" {
		return "", nil, []error{fmt.Errorf("REPLACE sourceId must not be empty")}
	}
	collection, err := evaluator.EvalAnyExpression(*mapping.IterateOver, evalCtx.CloneWithVariables(values))
	if err != nil {
		return "", nil, []error{fmt.Errorf("REPLACE iterateOver: %w", err)}
	}
	list, ok := types.DefaultTypeAdapter.NativeToValue(collection).(traits.Lister)
	if !ok {
		return "", nil, []error{fmt.Errorf("REPLACE iterateOver must evaluate to a list")}
	}
	if list.Size() == types.Int(0) {
		return source, nil, nil
	}
	relations, errs := convertToRelations(evaluator, mapper, evalCtx, mapping)
	if len(errs) != 0 {
		return "", nil, errs
	}
	for _, relation := range relations {
		if relation.SourceIdentifier != source {
			return "", nil, []error{fmt.Errorf("REPLACE relations must share record-level sourceId %q", source)}
		}
		// Keep set-owned contributions separate from incremental emissions and other publishers.
		identity := fmt.Sprintf("%d:%s%s", len(relationSetPublisher), relationSetPublisher, relation.ExternalId)
		digest := sha256.Sum256([]byte(identity))
		relation.ExternalId = "urn:otel:relation-set:v1:" + hex.EncodeToString(digest[:])
	}
	return source, relations, nil
}
