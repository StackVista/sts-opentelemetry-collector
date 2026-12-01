package internal

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/traits"
	topostreamv1 "github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/generated/topostream/topo_stream.v1"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
)

const maxRelationFanOut = 1000

func convertToRelations(
	evaluator ExpressionEvaluator,
	mapper *Mapper,
	evalContext *ExpressionEvalContext,
	mapping *settingsproto.OtelRelationMapping,
) ([]*topostreamv1.TopologyStreamRelation, []error) {
	if mapping.IterateOver == nil {
		relation, errs := convertToRelation(evaluator, mapper, evalContext, mapping)
		if len(errs) != 0 {
			return nil, errs
		}
		return []*topostreamv1.TopologyStreamRelation{relation}, nil
	}
	variables, errs := EvalVariables(evaluator, evalContext, mapping.Vars)
	if len(errs) != 0 {
		return nil, errs
	}
	recordContext := evalContext.CloneWithVariables(variables)
	collection, err := evaluator.EvalAnyExpression(*mapping.IterateOver, recordContext)
	if err != nil {
		return nil, []error{fmt.Errorf("iterateOver: %w", err)}
	}
	list, ok := types.DefaultTypeAdapter.NativeToValue(collection).(traits.Lister)
	if !ok {
		return nil, []error{fmt.Errorf("iterateOver must evaluate to a list, got %T", collection)}
	}
	size, ok := list.Size().(types.Int)
	if !ok {
		return nil, []error{fmt.Errorf("iterateOver returned a list with an invalid size")}
	}
	if size > maxRelationFanOut {
		return nil, []error{fmt.Errorf("iterateOver exceeds the limit of %d relations per record", maxRelationFanOut)}
	}
	var relations []*topostreamv1.TopologyStreamRelation
	seen := make(map[string]struct{})
	iterator := list.Iterator()
	for index := 0; iterator.HasNext() == types.True; index++ {
		itemContext := recordContext.CloneWithVariables(variables)
		itemContext.Item = iterator.Next()
		relation, itemErrors := mapper.MapRelation(mapping, evaluator, itemContext)
		if len(itemErrors) != 0 {
			for _, itemError := range itemErrors {
				errs = append(errs, fmt.Errorf("iterateOver item %d: %w", index, itemError))
			}
			continue
		}
		identifier, err := fanOutRelationID(relation)
		if err != nil {
			errs = append(errs, fmt.Errorf("iterateOver item %d identity: %w", index, err))
			continue
		}
		relation.ExternalId = identifier
		if _, exists := seen[relation.ExternalId]; !exists {
			relations = append(relations, relation)
			seen[relation.ExternalId] = struct{}{}
		}
	}
	// Partial output must never look like a valid complete relationship set.
	if len(errs) != 0 {
		return nil, errs
	}
	return relations, nil
}

func fanOutRelationID(relation *topostreamv1.TopologyStreamRelation) (string, error) {
	encoded, err := json.Marshal([]string{relation.SourceIdentifier, relation.TargetIdentifier, relation.TypeName})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return "urn:otel:relation:v1:" + hex.EncodeToString(digest[:]), nil
}
