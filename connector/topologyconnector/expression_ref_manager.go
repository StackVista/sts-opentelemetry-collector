package topologyconnector

import (
	"sort"
	"sync"

	"github.com/google/cel-go/cel"
	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/internal"
	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/types"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"go.uber.org/zap"
)

// ExpressionRefManager should perform best-effort extraction of referenced variables
// and attribute keys from mapping expressions.
//
// All errors during expression parsing or type-checking should intentionally be ignored.
// Missing or invalid expressions simply result in fewer extracted references.
type ExpressionRefManager interface {
	Update(
		signals []settingsproto.OtelInputSignal,
		componentMappings map[settingsproto.OtelInputSignal][]settingsproto.OtelComponentMapping,
		relationMappings map[settingsproto.OtelInputSignal][]settingsproto.OtelRelationMapping,
	)

	Current(signal settingsproto.OtelInputSignal, mappingIdentifier string) *types.ExpressionRefSummary
}

type DefaultExpressionRefManager struct {
	logger    *zap.Logger
	evaluator internal.ExpressionEvaluator

	mu sync.RWMutex
	// signal -> mappingIdentifier -> summary
	expressionRefSummaries map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary
}

func NewExpressionRefManager(
	logger *zap.Logger,
	evaluator internal.ExpressionEvaluator,
) *DefaultExpressionRefManager {
	return &DefaultExpressionRefManager{
		logger:    logger,
		evaluator: evaluator,
		expressionRefSummaries: make(
			map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary,
		),
	}
}

// Update walks the CEL ASTs of mapping expressions to precompute referenced vars and attribute keys used by mappings
// for each signal.
func (p *DefaultExpressionRefManager) Update(
	signals []settingsproto.OtelInputSignal,
	componentMappings map[settingsproto.OtelInputSignal][]settingsproto.OtelComponentMapping,
	relationMappings map[settingsproto.OtelInputSignal][]settingsproto.OtelRelationMapping,
) {
	p.logger.Debug("ExpressionRefManager processing snapshot update",
		zap.Int("signal_count", len(signals)))

	summariesBySignalUpdate := make(map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary)

	for _, sig := range signals {
		summariesBySignal := make(map[string]*types.ExpressionRefSummary)

		for _, cm := range componentMappings[sig] {
			refSummary := p.collectRefsForComponent(&cm)
			if refSummary != nil {
				summariesBySignal[cm.GetIdentifier()] = refSummary
			}
		}
		for _, rm := range relationMappings[sig] {
			refSummary := p.collectRefsForRelation(&rm)
			if refSummary != nil {
				summariesBySignal[rm.GetIdentifier()] = refSummary
			}
		}

		if len(summariesBySignal) > 0 {
			summariesBySignalUpdate[sig] = summariesBySignal
		}
	}

	p.mu.Lock()
	p.expressionRefSummaries = summariesBySignalUpdate
	p.mu.Unlock()

	p.logger.Debug("ExpressionRefManager update complete",
		zap.Int("total_refs", p.countTotalRefs(summariesBySignalUpdate)))
}

func (p *DefaultExpressionRefManager) countTotalRefs(
	refs map[settingsproto.OtelInputSignal]map[string]*types.ExpressionRefSummary,
) int {
	count := 0
	for _, m := range refs {
		count += len(m)
	}
	return count
}

func (p *DefaultExpressionRefManager) Current(
	signal settingsproto.OtelInputSignal, mappingIdentifier string,
) *types.ExpressionRefSummary {
	p.mu.RLock()
	defer p.mu.RUnlock()

	bySignal, ok := p.expressionRefSummaries[signal]
	if !ok {
		return nil
	}

	return bySignal[mappingIdentifier]
}

func (p *DefaultExpressionRefManager) collectRefsForComponent(
	m *settingsproto.OtelComponentMapping,
) *types.ExpressionRefSummary {
	agg := newExpressionRefAggregator(p.logger)

	// input not being walked - it's already processed at this point (via the signal traverser/visitor)

	// variables
	if m.Vars != nil {
		for _, v := range *m.Vars {
			agg.walkAny(p.evaluator, v.Value)
		}
	}

	// core outputs
	agg.walkString(p.evaluator, m.Output.Identifier)
	agg.walkString(p.evaluator, m.Output.Name)
	agg.walkString(p.evaluator, m.Output.TypeName)
	p.collectRefsForComponentFieldMapping(agg, m.Output.Optional)
	p.collectRefsForComponentFieldMapping(agg, m.Output.Required)

	return agg.toSummary()
}

func (p *DefaultExpressionRefManager) collectRefsForComponentFieldMapping(
	agg *expressionRefAggregator,
	componentFieldMapping *settingsproto.OtelComponentMappingFieldMapping,
) {
	if componentFieldMapping != nil {
		if componentFieldMapping.AdditionalIdentifiers != nil {
			for _, e := range *componentFieldMapping.AdditionalIdentifiers {
				agg.walkString(p.evaluator, e)
			}
		}
		if componentFieldMapping.Tags != nil {
			for _, tm := range *componentFieldMapping.Tags {
				if decoded, err := internal.DecodeTagMapping(tm); err == nil {
					agg.walkAny(p.evaluator, decoded.Source)
				}
			}
		}
		if componentFieldMapping.Properties != nil {
			for _, pm := range *componentFieldMapping.Properties {
				if decoded, err := internal.DecodePropertyMapping(pm); err == nil {
					agg.walkAny(p.evaluator, decoded.Source)
				}
			}
		}
		if componentFieldMapping.Version != nil {
			agg.walkOptionalString(p.evaluator, componentFieldMapping.Version)
		}
		if componentFieldMapping.Configuration != nil {
			agg.walkOptionalAny(p.evaluator, componentFieldMapping.Configuration)
		}
		if componentFieldMapping.Status != nil {
			agg.walkOptionalAny(p.evaluator, componentFieldMapping.Status)
		}
	}
}

func (p *DefaultExpressionRefManager) collectRefsForRelation(
	m *settingsproto.OtelRelationMapping,
) *types.ExpressionRefSummary {
	agg := newExpressionRefAggregator(p.logger)

	// input not being walked - it's already processed at this point (via the signal traverser/visitor)

	// variables
	if m.Vars != nil {
		for _, v := range *m.Vars {
			agg.walkAny(p.evaluator, v.Value)
		}
	}

	// outputs
	agg.walkString(p.evaluator, m.Output.SourceId)
	agg.walkString(p.evaluator, m.Output.TargetId)
	agg.walkString(p.evaluator, m.Output.TypeName)
	agg.walkString(p.evaluator, m.Output.DependencyType)

	return agg.toSummary()
}

// expressionRefAggregator accumulates references using the ExpressionAstWalker and reduces them
// to ExpressionRefSummary.

type entityFieldSelector struct {
	// the entity is read whole, e.g. optional.of(resource) – hash all of it
	all bool

	// attributes["*"] – hash the entire attribute map
	allAttributes bool

	// attributes["key"]
	attributeKeys map[string]struct{}

	// top-level fields (e.g. span.name, metric.unit)
	fieldKeys map[string]struct{}
}

func newEntityFieldSelector() entityFieldSelector {
	return entityFieldSelector{
		attributeKeys: make(map[string]struct{}),
		fieldKeys:     make(map[string]struct{}),
	}
}

type expressionRefAggregator struct {
	logger *zap.Logger

	span      entityFieldSelector
	log       entityFieldSelector
	datapoint entityFieldSelector
	metric    entityFieldSelector
	scope     entityFieldSelector
	resource  entityFieldSelector

	hasValidExpr bool
}

func newExpressionRefAggregator(logger *zap.Logger) *expressionRefAggregator {
	return &expressionRefAggregator{
		logger:       logger,
		span:         newEntityFieldSelector(),
		log:          newEntityFieldSelector(),
		datapoint:    newEntityFieldSelector(),
		metric:       newEntityFieldSelector(),
		scope:        newEntityFieldSelector(),
		resource:     newEntityFieldSelector(),
		hasValidExpr: false,
	}
}

func (r *expressionRefAggregator) walkString(
	eval internal.ExpressionEvaluator,
	expr settingsproto.OtelStringExpression,
) {
	astRes, err := eval.GetStringExpressionAST(expr)
	if err != nil || astRes == nil || astRes.CheckedAST == nil {
		return
	}
	r.hasValidExpr = true
	r.walkAST(astRes.CheckedAST)
}

func (r *expressionRefAggregator) walkOptionalString(
	eval internal.ExpressionEvaluator,
	expr *settingsproto.OtelStringExpression,
) {
	if expr == nil {
		return
	}
	r.walkString(eval, *expr)
}

func (r *expressionRefAggregator) walkAny(
	eval internal.ExpressionEvaluator,
	expr settingsproto.OtelAnyExpression,
) {
	astRes, err := eval.GetAnyExpressionAST(expr)
	if err != nil || astRes == nil || astRes.CheckedAST == nil {
		return
	}
	r.hasValidExpr = true
	r.walkAST(astRes.CheckedAST)
}

func (r *expressionRefAggregator) walkOptionalAny(
	eval internal.ExpressionEvaluator,
	expr *settingsproto.OtelAnyExpression,
) {
	if expr == nil {
		return
	}
	r.walkAny(eval, *expr)
}

// walkAST processes a checked CEL AST and accumulates field/attribute references
// into the corresponding entityFieldSelector.
//
// Current behavior:
//   - "datapoint" root: adds keys from datapoint.attributes
//   - "span" root: adds fields/keys from span and span.attributes
//   - "metric" root: adds keys from metric.attributes
//   - "scope" root: adds fields from scope
//   - "resource" root: adds keys from resource.atttributes
//
// IMPORTANT: If a new type of input is added (e.g., logs, events) or a new root
// is introduced in the mapping expressions, this function must be extended
// to correctly accumulate references for deduplication purposes.
//
// Also, if additional roots are supported, make sure to update:
//   - types.ExpressionRefSummary
//   - expressionRefAggregator.toSummary()
//   - collectRefsForComponent / collectRefsForRelation
func (r *expressionRefAggregator) walkAST(checked *cel.Ast) {
	walker := internal.NewExpressionAstWalker()
	walker.Walk(checked.NativeRep().Expr())

	for _, ref := range walker.GetReferences() {
		switch ref.Root {
		case "span":
			r.walkAttributeRef(&r.span, ref)

		case "log":
			r.walkAttributeRef(&r.log, ref)

		case "datapoint":
			r.walkAttributeRef(&r.datapoint, ref)

		case "metric":
			r.walkAttributeRef(&r.metric, ref)

		case "scope":
			r.walkAttributeRef(&r.scope, ref)

		case "resource":
			r.walkAttributeRef(&r.resource, ref)

		case "vars":
			// ignored: vars resolve to resource/scope/datapoint/span/metric data

		default:
			r.logger.Debug(
				"Unknown expression ref root detected; consider updating walkAST and toSummary",
				zap.String("root", ref.Root),
			)
		}
	}
}

func (r *expressionRefAggregator) walkAttributeRef(
	sel *entityFieldSelector,
	ref internal.Reference,
) {
	if len(ref.Path) == 0 {
		sel.all = true
		return
	}

	if ref.Path[0] != "attributes" {
		// Nested accesses must hash the containing field, including the log body.
		sel.fieldKeys[ref.Path[0]] = struct{}{}
		return
	}

	if sel.allAttributes {
		return
	}

	if len(ref.Path) == 1 {
		sel.allAttributes = true
		sel.attributeKeys = nil
		return
	}

	sel.attributeKeys[ref.Path[1]] = struct{}{}
}

func (r *expressionRefAggregator) toSummary() *types.ExpressionRefSummary {
	if !r.hasValidExpr {
		return nil
	}

	return types.NewExpressionRefSummary(
		selectorToSummary(r.span),
		selectorToSummary(r.log),
		selectorToSummary(r.datapoint),
		selectorToSummary(r.metric),
		selectorToSummary(r.scope),
		selectorToSummary(r.resource),
	)
}

func selectorToSummary(sel entityFieldSelector) types.EntityRefSummary {
	return types.NewEntityRefSummary(
		sel.all,
		sel.allAttributes,
		setKeys(sel.attributeKeys),
		setKeys(sel.fieldKeys),
	)
}

func setKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
