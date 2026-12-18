package internal

import (
	"context"
	"errors"
	"fmt"

	topostreamv1 "github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/generated/topostream/topo_stream.v1"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
)

func fanOutIdentityContexts(
	evaluator ExpressionEvaluator,
	evalCtx *ExpressionEvalContext,
	variables *[]settingsproto.OtelVariableMapping,
	iteration *settingsproto.OtelAnyExpression,
	expressions ...settingsproto.OtelStringExpression,
) ([]*ExpressionEvalContext, []error) {
	needed := CollectVarReferences(evaluator, expressions...)
	if iteration != nil && needed != nil {
		ast, err := evaluator.GetAnyExpressionAST(*iteration)
		if err != nil || ast == nil || ast.CheckedAST == nil {
			return nil, []error{fmt.Errorf("iterateOver must be a valid record-level expression")}
		}
		walker := NewExpressionAstWalker()
		walker.Walk(ast.CheckedAST.NativeRep().Expr())
		for name := range walker.GetVarReferences() {
			needed[name] = struct{}{}
		}
	}
	filtered := FilterVarsByName(variables, needed)
	return iterateContexts(evaluator, evalCtx, &filtered, iteration)
}

func (v *MappingContext[T]) handleComponentBatch(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	mapping settingsproto.OtelComponentMapping,
	deleting bool,
) {
	var contexts []*ExpressionEvalContext
	var errs []error
	if deleting {
		contexts, errs = fanOutIdentityContexts(
			v.BaseCtx.Evaluator, evalCtx, mapping.Vars, mapping.IterateOver, mapping.Output.Identifier,
		)
	} else {
		contexts, errs = iterateContexts(v.BaseCtx.Evaluator, evalCtx, mapping.Vars, mapping.IterateOver)
	}
	timestamp := v.effectiveCollectionTimestamp(evalCtx)
	var messages []MessageWithKey
	for index, item := range contexts {
		if deleting {
			id, err := v.BaseCtx.Evaluator.EvalStringExpression(mapping.Output.Identifier, item)
			if err == nil {
				err = validateIncrementalID(id)
			}
			if err == nil && id == "" {
				err = errors.New("identifier must not be empty")
			}
			if err != nil || id == "" {
				errs = append(errs, fmt.Errorf("iterateOver item %d has an invalid component identifier: %w", index, err))
				continue
			}
			messages = append(messages, *ComponentDeleteToMessageWithKey(id, mapping, timestamp))
		} else {
			component, errors := v.BaseCtx.Mapper.MapComponent(&mapping, v.BaseCtx.Evaluator, item)
			if len(errors) > 0 {
				errs = append(errs, fmt.Errorf("iterateOver item %d: %v", index, errors))
				continue
			}
			if err := validateIncrementalID(component.ExternalId); err != nil {
				errs = append(errs, err)
				continue
			}
			messages = append(messages, *OutputToMessageWithKey(
				component, mapping, timestamp,
				func() []*topostreamv1.TopologyStreamComponent {
					return []*topostreamv1.TopologyStreamComponent{component}
				},
				func() []*topostreamv1.TopologyStreamRelation { return nil },
			))
		}
	}
	if len(errs) > 0 {
		*v.BaseCtx.Results = append(*v.BaseCtx.Results, *ErrorsToMessageWithKey(&errs, mapping, timestamp))
		v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, settingsproto.SettingTypeOtelComponentMapping, v.BaseCtx.Signal)
		return
	}
	*v.BaseCtx.Results = append(*v.BaseCtx.Results, messages...)
	v.BaseCtx.MetricsRecorder.IncTopologyProduced(
		ctx, int64(len(messages)), settingsproto.SettingTypeOtelComponentMapping, v.BaseCtx.Signal,
	)
}

func (v *MappingContext[T]) handleRelationBatchDelete(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	mapping settingsproto.OtelRelationMapping,
) {
	evaluator := v.BaseCtx.Evaluator
	contexts, errs := fanOutIdentityContexts(
		evaluator, evalCtx, mapping.Vars, mapping.IterateOver,
		mapping.Output.SourceId, mapping.Output.TargetId, mapping.Output.TypeName,
	)
	timestamp := v.effectiveCollectionTimestamp(evalCtx)
	var messages []MessageWithKey
	for index, item := range contexts {
		source, sourceErr := evaluator.EvalStringExpression(mapping.Output.SourceId, item)
		target, targetErr := evaluator.EvalStringExpression(mapping.Output.TargetId, item)
		typeName, typeErr := evaluator.EvalStringExpression(mapping.Output.TypeName, item)
		if sourceErr == nil && source == "" {
			sourceErr = errors.New("source identifier must not be empty")
		}
		if targetErr == nil && target == "" {
			targetErr = errors.New("target identifier must not be empty")
		}
		if sourceErr != nil || targetErr != nil || typeErr != nil || source == "" || target == "" {
			errs = append(errs, fmt.Errorf(
				"iterateOver item %d has invalid relation identity: %w", index, errors.Join(sourceErr, targetErr, typeErr),
			))
			continue
		}
		id, err := fanOutRelationID(&topostreamv1.TopologyStreamRelation{
			SourceIdentifier: source, TargetIdentifier: target, TypeName: typeName,
		})
		if err != nil {
			errs = append(errs, err)
			continue
		}
		messages = append(messages, *RelationDeleteToMessageWithKey(id, mapping, timestamp))
	}
	if len(errs) > 0 {
		*v.BaseCtx.Results = append(*v.BaseCtx.Results, *ErrorsToMessageWithKey(&errs, mapping, timestamp))
		v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, settingsproto.SettingTypeOtelRelationMapping, v.BaseCtx.Signal)
		return
	}
	*v.BaseCtx.Results = append(*v.BaseCtx.Results, messages...)
	v.BaseCtx.MetricsRecorder.IncTopologyProduced(
		ctx, int64(len(messages)), settingsproto.SettingTypeOtelRelationMapping, v.BaseCtx.Signal,
	)
}
