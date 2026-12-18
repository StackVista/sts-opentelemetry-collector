package internal

import (
	"context"
	"fmt"
	"time"

	topostreamv1 "github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/generated/topostream/topo_stream.v1"
	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/types"

	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/metrics"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"go.uber.org/zap"
)

// Action represents a resolved mapping action.
type Action string

// Action constants
const (
	ActionContinue Action = "CONTINUE"
	ActionCreate   Action = "CREATE"
	ActionDelete   Action = "DELETE"
	ActionReplace  Action = "REPLACE"
)

// MappingHandler evaluates mapping conditions and triggers mapping execution.
type MappingHandler[T settingsproto.SettingExtension] struct {
	MappingCtx *MappingContext[T]

	// ExecuteMappingFunc is called to execute the mapping for a given action.
	// The action parameter is the resolved action string (e.g., ActionCreate, ActionDelete).
	// In tests, it can be overridden to record calls.
	ExecuteMappingFunc func(ctx context.Context, evalCtx *ExpressionEvalContext, action Action)
}

// NewMappingHandler creates a new handler. In production, ExecuteMappingFunc defaults to MappingCtx.ExecuteMapping
func NewMappingHandler[T settingsproto.SettingExtension](ctx *MappingContext[T]) *MappingHandler[T] {
	h := &MappingHandler[T]{MappingCtx: ctx}
	h.ExecuteMappingFunc = ctx.ExecuteMapping
	return h
}

func (h *MappingHandler[T]) HandleVisitLevel(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	action *settingsproto.OtelStringExpression,
	condition *settingsproto.OtelBooleanExpression,
) VisitResult {
	ok := h.evaluateCondition(evalCtx, condition)

	if !ok {
		return VisitSkip
	}

	act, err := h.evaluateAction(evalCtx, action)
	if err != nil {
		return VisitSkip
	}

	switch act {
	case ActionCreate, ActionDelete, ActionReplace:
		h.ExecuteMappingFunc(ctx, evalCtx, act)
		return VisitSkip
	case ActionContinue:
		return VisitContinue
	default:
		return VisitSkip
	}
}

// HandleTerminalVisit doesn't return a VisitResult.
// Individual DELETE requires LOGS; an explicit set can be cleared from any signal.
func (h *MappingHandler[T]) HandleTerminalVisit(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	action *settingsproto.OtelStringExpression,
	condition *settingsproto.OtelBooleanExpression,
) {
	ok := h.evaluateCondition(evalCtx, condition)
	if !ok {
		return
	}

	act, err := h.evaluateAction(evalCtx, action)
	if err != nil {
		return
	}

	switch act {
	case ActionCreate, ActionReplace:
		h.ExecuteMappingFunc(ctx, evalCtx, act)
	case ActionDelete:
		setID, _ := topologySetConfig(any(h.MappingCtx.Mapping))
		if h.MappingCtx.BaseCtx.Signal == settingsproto.LOGS || setID != nil {
			h.ExecuteMappingFunc(ctx, evalCtx, act)
		}
	case ActionContinue:
		// Terminal level with CONTINUE: nothing to do
	}
}

// evaluateAction evaluates an action expression and returns the resolved Action.
// Returns ActionContinue if action is nil (default).
func (h *MappingHandler[T]) evaluateAction(
	evalCtx *ExpressionEvalContext,
	action *settingsproto.OtelStringExpression,
) (Action, error) {
	if action == nil {
		return ActionContinue, nil
	}

	act, err := h.MappingCtx.BaseCtx.Evaluator.EvalStringExpression(*action, evalCtx)
	if err != nil {
		return "", fmt.Errorf("failed to evaluate action expression: %w", err)
	}

	switch Action(act) {
	case ActionContinue, ActionCreate, ActionDelete, ActionReplace:
		return Action(act), nil
	default:
		return "", fmt.Errorf("unknown action value: %q, expected one of CONTINUE, CREATE, DELETE, REPLACE", act)
	}
}

// evaluateCondition checks a condition safely with defaults.
func (h *MappingHandler[T]) evaluateCondition(
	evalCtx *ExpressionEvalContext,
	condition *settingsproto.OtelBooleanExpression,
) bool {
	// Default: true if condition not provided
	if condition == nil {
		return true
	}

	ok, err := h.MappingCtx.BaseCtx.Evaluator.EvalBooleanExpression(*condition, evalCtx)
	if err != nil {
		h.MappingCtx.BaseCtx.Logger.Debug("Condition evaluation error (treated as false)",
			zap.String("mapping", h.MappingCtx.Mapping.GetIdentifier()),
			zap.String("condition", condition.Expression),
			zap.Error(err),
			h.evalCtxSummary(evalCtx),
		)
		return false
	}
	return ok
}

// evalCtxSummary returns a zap field summarizing what data is available in the eval context.
func (h *MappingHandler[T]) evalCtxSummary(evalCtx *ExpressionEvalContext) zap.Field {
	summary := make(map[string]any)
	if evalCtx.Log != nil {
		logMap := evalCtx.Log.ToMap()
		summary["log.eventName"] = logMap["eventName"]
		summary["log.attributes"] = logMap["attributes"]
	}
	if evalCtx.Resource != nil {
		summary["resource.attributes"] = evalCtx.Resource.ToMap()["attributes"]
	}
	return zap.Any("evalCtx", summary)
}

// BaseContext contains shared dependencies used by all mapping contexts.
type BaseContext struct {
	Logger                 *zap.Logger
	Signal                 settingsproto.OtelInputSignal
	Mapper                 *Mapper
	Evaluator              ExpressionEvaluator
	Deduplicator           Deduplicator
	ExpressionRefSummaries map[string]*types.ExpressionRefSummary
	CollectionTimestamp    int64
	MetricsRecorder        metrics.ConnectorMetricsRecorder
	Results                *[]MessageWithKey
}

// MappingContext binds a specific mapping (component or relation) to its runtime (dependency) context.
type MappingContext[T settingsproto.SettingExtension] struct {
	BaseCtx BaseContext
	Mapping T
}

// effectiveCollectionTimestamp returns the per-element collection time from the eval context when present,
// falling back to the collector's processing time (BaseCtx.CollectionTimestamp).
func (v *MappingContext[T]) effectiveCollectionTimestamp(evalCtx *ExpressionEvalContext) int64 {
	if evalCtx != nil && evalCtx.CollectionTimestampMs != 0 {
		return evalCtx.CollectionTimestampMs
	}
	return v.BaseCtx.CollectionTimestamp
}

// ExecuteMapping evaluates and executes a mapping of type T for the given action.
func (v *MappingContext[T]) ExecuteMapping(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	action Action,
) {
	if setID, _ := topologySetConfig(any(v.Mapping)); setID != nil && action != ActionContinue {
		v.handleTopologySet(ctx, evalCtx, action)
		return
	}
	switch action {
	case ActionReplace:
		errs := []error{fmt.Errorf("REPLACE requires setId")}
		*v.BaseCtx.Results = append(
			*v.BaseCtx.Results, *ErrorsToMessageWithKey(&errs, v.Mapping, v.effectiveCollectionTimestamp(evalCtx)),
		)
		kind := settingsproto.SettingTypeOtelRelationMapping
		if _, ok := any(v.Mapping).(settingsproto.OtelComponentMapping); ok {
			kind = settingsproto.SettingTypeOtelComponentMapping
		}
		v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, kind, v.BaseCtx.Signal)
	case ActionCreate:
		// Perform pre-mapping deduplication for CREATE
		send := v.BaseCtx.Deduplicator.ShouldSend(
			v.Mapping.GetIdentifier(), v.BaseCtx.Signal, evalCtx,
			time.Duration(v.Mapping.GetExpireAfterMs())*time.Millisecond,
		)
		if !send {
			return
		}

		switch mapping := any(v.Mapping).(type) {
		case settingsproto.OtelComponentMapping:
			if mapping.IterateOver != nil {
				v.handleComponentBatch(ctx, evalCtx, mapping, false)
			} else {
				v.handleComponent(ctx, evalCtx, mapping)
			}
		case settingsproto.OtelRelationMapping:
			v.handleRelation(ctx, evalCtx, mapping)
		default:
		}
	case ActionDelete:
		switch mapping := any(v.Mapping).(type) {
		case settingsproto.OtelComponentMapping:
			if mapping.IterateOver != nil {
				v.handleComponentBatch(ctx, evalCtx, mapping, true)
			} else {
				v.handleComponentDelete(ctx, evalCtx, mapping)
			}
		case settingsproto.OtelRelationMapping:
			if mapping.IterateOver != nil {
				v.handleRelationBatchDelete(ctx, evalCtx, mapping)
			} else {
				v.handleRelationDelete(ctx, evalCtx, mapping)
			}
		default:
		}
	case ActionContinue:
		// CONTINUE at execution level: nothing to do
	}
}

func (v *MappingContext[T]) handleComponentDelete(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	mapping settingsproto.OtelComponentMapping,
) {
	collectionTimestamp := v.effectiveCollectionTimestamp(evalCtx)
	// Only evaluate variables referenced by the identifier — a delete-shaped input may
	// be missing fields used by other variables, and forcing those to evaluate would
	// fail the entire DELETE. nil neededVars falls back to evaluating all variables.
	neededVars := CollectVarReferences(v.BaseCtx.Evaluator, mapping.Output.Identifier)
	filteredVars := FilterVarsByName(mapping.Vars, neededVars)
	evaluatedVars, errs := EvalVariables(v.BaseCtx.Evaluator, evalCtx, &filteredVars)
	if errs != nil {
		*v.BaseCtx.Results = append(
			*v.BaseCtx.Results,
			*ErrorsToMessageWithKey(&errs, mapping, collectionTimestamp),
		)
		v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, settingsproto.SettingTypeOtelComponentMapping, v.BaseCtx.Signal)
		return
	}
	evalCtxWithVars := evalCtx.CloneWithVariables(evaluatedVars)

	externalID, err := v.BaseCtx.Evaluator.EvalStringExpression(mapping.Output.Identifier, evalCtxWithVars)
	if err == nil {
		err = validateIncrementalID(externalID)
	}
	if err != nil {
		errs := []error{err}
		*v.BaseCtx.Results = append(
			*v.BaseCtx.Results,
			*ErrorsToMessageWithKey(&errs, mapping, collectionTimestamp),
		)
		v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, settingsproto.SettingTypeOtelComponentMapping, v.BaseCtx.Signal)
		return
	}

	*v.BaseCtx.Results = append(
		*v.BaseCtx.Results,
		*ComponentDeleteToMessageWithKey(externalID, mapping, collectionTimestamp),
	)
	v.BaseCtx.MetricsRecorder.IncTopologyProduced(ctx, 1, settingsproto.SettingTypeOtelComponentMapping, v.BaseCtx.Signal)
}

func (v *MappingContext[T]) handleRelationDelete(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	mapping settingsproto.OtelRelationMapping,
) {
	collectionTimestamp := v.effectiveCollectionTimestamp(evalCtx)
	// Only evaluate variables referenced by sourceId/targetId — see handleComponentDelete for rationale.
	neededVars := CollectVarReferences(v.BaseCtx.Evaluator, mapping.Output.SourceId, mapping.Output.TargetId)
	filteredVars := FilterVarsByName(mapping.Vars, neededVars)
	evaluatedVars, errs := EvalVariables(v.BaseCtx.Evaluator, evalCtx, &filteredVars)
	if errs != nil {
		*v.BaseCtx.Results = append(
			*v.BaseCtx.Results,
			*ErrorsToMessageWithKey(&errs, mapping, collectionTimestamp),
		)
		v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, settingsproto.SettingTypeOtelRelationMapping, v.BaseCtx.Signal)
		return
	}
	evalCtxWithVars := evalCtx.CloneWithVariables(evaluatedVars)

	sourceID, sourceErr := v.BaseCtx.Evaluator.EvalStringExpression(mapping.Output.SourceId, evalCtxWithVars)
	targetID, targetErr := v.BaseCtx.Evaluator.EvalStringExpression(mapping.Output.TargetId, evalCtxWithVars)
	if sourceErr != nil || targetErr != nil {
		evalErrs := make([]error, 0, 2)
		if sourceErr != nil {
			evalErrs = append(evalErrs, sourceErr)
		}
		if targetErr != nil {
			evalErrs = append(evalErrs, targetErr)
		}
		*v.BaseCtx.Results = append(
			*v.BaseCtx.Results,
			*ErrorsToMessageWithKey(&evalErrs, mapping, collectionTimestamp),
		)
		v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, settingsproto.SettingTypeOtelRelationMapping, v.BaseCtx.Signal)
		return
	}

	externalID := sourceID + "-" + targetID
	if err := validateIncrementalID(externalID); err != nil {
		errs := []error{err}
		*v.BaseCtx.Results = append(*v.BaseCtx.Results, *ErrorsToMessageWithKey(&errs, mapping, collectionTimestamp))
		v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, settingsproto.SettingTypeOtelRelationMapping, v.BaseCtx.Signal)
		return
	}
	*v.BaseCtx.Results = append(
		*v.BaseCtx.Results,
		*RelationDeleteToMessageWithKey(externalID, mapping, collectionTimestamp),
	)
	v.BaseCtx.MetricsRecorder.IncTopologyProduced(ctx, 1, settingsproto.SettingTypeOtelRelationMapping, v.BaseCtx.Signal)
}

func (v *MappingContext[T]) handleComponent(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	mapping settingsproto.OtelComponentMapping,
) {
	componentMappingStart := time.Now()
	collectionTimestamp := v.effectiveCollectionTimestamp(evalCtx)

	component, errs := convertToComponent(v.BaseCtx.Evaluator, v.BaseCtx.Mapper, evalCtx, &mapping)
	if component != nil {
		*v.BaseCtx.Results = append(
			*v.BaseCtx.Results,
			*OutputToMessageWithKey(
				component, mapping, collectionTimestamp,
				func() []*topostreamv1.TopologyStreamComponent {
					return []*topostreamv1.TopologyStreamComponent{component}
				},
				func() []*topostreamv1.TopologyStreamRelation {
					return nil
				},
			),
		)
		v.BaseCtx.MetricsRecorder.IncTopologyProduced(ctx, 1, settingsproto.SettingTypeOtelComponentMapping, v.BaseCtx.Signal)
	}
	if errs != nil {
		*v.BaseCtx.Results = append(
			*v.BaseCtx.Results,
			*ErrorsToMessageWithKey(&errs, mapping, collectionTimestamp),
		)
		v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, settingsproto.SettingTypeOtelComponentMapping, v.BaseCtx.Signal)
	}

	componentMappingDuration := time.Since(componentMappingStart)
	v.BaseCtx.MetricsRecorder.RecordMappingDuration(
		ctx,
		componentMappingDuration,
		v.BaseCtx.Signal,
		settingsproto.SettingTypeOtelComponentMapping,
		v.Mapping.GetIdentifier(),
	)
}

func (v *MappingContext[T]) handleRelation(
	ctx context.Context,
	evalCtx *ExpressionEvalContext,
	mapping settingsproto.OtelRelationMapping,
) {
	collectionTimestamp := v.effectiveCollectionTimestamp(evalCtx)
	relations, errs := convertToRelations(v.BaseCtx.Evaluator, v.BaseCtx.Mapper, evalCtx, &mapping)
	for _, relation := range relations {
		*v.BaseCtx.Results = append(
			*v.BaseCtx.Results,
			*OutputToMessageWithKey(
				relation, mapping, collectionTimestamp,
				func() []*topostreamv1.TopologyStreamComponent { return nil },
				func() []*topostreamv1.TopologyStreamRelation { return []*topostreamv1.TopologyStreamRelation{relation} },
			),
		)
		v.BaseCtx.MetricsRecorder.IncTopologyProduced(ctx, 1, settingsproto.SettingTypeOtelRelationMapping, v.BaseCtx.Signal)
	}
	if errs != nil {
		*v.BaseCtx.Results = append(
			*v.BaseCtx.Results,
			*ErrorsToMessageWithKey(&errs, mapping, collectionTimestamp),
		)
		v.BaseCtx.MetricsRecorder.IncMappingErrors(ctx, 1, settingsproto.SettingTypeOtelRelationMapping, v.BaseCtx.Signal)
	}
}

func convertToComponent(
	expressionEvaluator ExpressionEvaluator,
	mapper *Mapper,
	evalContext *ExpressionEvalContext,
	mapping *settingsproto.OtelComponentMapping,
) (*topostreamv1.TopologyStreamComponent, []error) {
	// at this point, we've done the condition filtering and can proceed to evaluate variables
	evaluatedVars, errs := EvalVariables(expressionEvaluator, evalContext, mapping.Vars)
	if errs != nil {
		return nil, errs
	}
	evalContextWithVars := evalContext.CloneWithVariables(evaluatedVars)

	component, err := mapper.MapComponent(mapping, expressionEvaluator, evalContextWithVars)
	if len(err) > 0 {
		return nil, err
	}
	if err := validateIncrementalID(component.ExternalId); err != nil {
		return nil, []error{err}
	}
	return component, nil
}

func convertToRelation(
	expressionEvaluator ExpressionEvaluator,
	mapper *Mapper,
	evalContext *ExpressionEvalContext,
	mapping *settingsproto.OtelRelationMapping,
) (*topostreamv1.TopologyStreamRelation, []error) {
	// at this point, we've done the condition filtering and can proceed to evaluate variables
	evaluatedVars, errs := EvalVariables(expressionEvaluator, evalContext, mapping.Vars)
	if errs != nil {
		return nil, errs
	}
	evalContextWithVars := evalContext.CloneWithVariables(evaluatedVars)

	relation, err := mapper.MapRelation(mapping, expressionEvaluator, evalContextWithVars)
	if len(err) > 0 {
		return nil, err
	}
	if err := validateIncrementalID(relation.ExternalId); err != nil {
		return nil, []error{err}
	}
	return relation, nil
}
