package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	topostreamv1 "github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/generated/topostream/topo_stream.v1"
	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/metrics"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"google.golang.org/protobuf/types/known/structpb"
)

type Mapper struct {
	regexCache *metrics.MeteredCache[string, *regexp.Regexp]
	// Decoded tag and property mappings, keyed by their JSON, so that the hot path does not decode the mapping unions.
	keyValueMappingCache *metrics.MeteredCache[string, KeyValueMapping]
}

// matchWholeKey stands in for an absent keyPattern, so that ${0} in a targetTemplate is the whole key.
var matchWholeKey = regexp.MustCompile(`(?s)^.*$`)

func NewMapper(ctx context.Context, tagRegexCacheSettings metrics.MeteredCacheSettings) *Mapper {
	mappingCacheSettings := metrics.MeteredCacheSettings{
		Size: tagRegexCacheSettings.Size,
		TTL:  tagRegexCacheSettings.TTL,
	}
	return &Mapper{
		regexCache:           metrics.NewCache[string, *regexp.Regexp](ctx, tagRegexCacheSettings, nil),
		keyValueMappingCache: metrics.NewCache[string, KeyValueMapping](ctx, mappingCacheSettings, nil),
	}
}

// MapComponent maps an OTEL span and variables to a TopologyStreamComponent based on the given mapping configuration.
// It evaluates expressions, constructs a component, and returns it along with any encountered conditionErrsLookup.
func (me *Mapper) MapComponent(
	mapping *settingsproto.OtelComponentMapping,
	expressionEvaluator ExpressionEvaluator,
	expressionEvalCtx *ExpressionEvalContext,
) (*topostreamv1.TopologyStreamComponent, []error) {
	errsToReturn := make([]error, 0)

	evalStr := func(expr settingsproto.OtelStringExpression, field string) string {
		val, err := expressionEvaluator.EvalStringExpression(expr, expressionEvalCtx)
		errsToReturn = joinError(errsToReturn, err, field, false)
		return val
	}
	evalOptStr := func(expr *settingsproto.OtelStringExpression, field string) *string {
		val, err := expressionEvaluator.EvalOptionalStringExpression(expr, expressionEvalCtx)
		errsToReturn = joinError(errsToReturn, err, field, true)
		return val
	}
	evalAnyExpr := func(expr *settingsproto.OtelAnyExpression, field string, ignoreErrors bool) interface{} {
		if expr == nil {
			return nil
		}
		val, err := expressionEvaluator.EvalAnyExpression(*expr, expressionEvalCtx)
		errsToReturn = joinError(errsToReturn, err, field, ignoreErrors)
		return val
	}

	identifier := evalStr(mapping.Output.Identifier, "identifier")
	allIdentifiers := make([]string, 0)
	allIdentifiers = append(allIdentifiers, identifier)
	if mapping.Output.Optional != nil && mapping.Output.Optional.AdditionalIdentifiers != nil {
		for i := range *mapping.Output.Optional.AdditionalIdentifiers {
			if id := evalOptStr(&(*mapping.Output.Optional.AdditionalIdentifiers)[i],
				"optional.additionalIdentifiers"); id != nil {

				allIdentifiers = append(allIdentifiers, *id)
			}
		}
	}
	if mapping.Output.Required != nil && mapping.Output.Required.AdditionalIdentifiers != nil {
		for _, expr := range *mapping.Output.Required.AdditionalIdentifiers {
			allIdentifiers = append(allIdentifiers, evalStr(expr, "required.additionalIdentifiers"))
		}
	}

	tags := make(map[string]string)
	properties := make(map[string]string)
	mergeResolved := func(into map[string]string, field string, optional bool, resolved map[string]string, errs []error) {
		for k, v := range resolved {
			into[k] = v
		}
		for _, err := range errs {
			errsToReturn = joinError(errsToReturn, err, field, optional)
		}
	}
	processFieldMapping := func(fieldMapping *settingsproto.OtelComponentMappingFieldMapping, optional bool) {
		if fieldMapping == nil {
			return
		}
		if fieldMapping.Tags != nil {
			resolved, errs := me.ResolveTagMappings(*fieldMapping.Tags, expressionEvaluator, expressionEvalCtx)
			mergeResolved(tags, "tags", optional, resolved, errs)
		}
		if fieldMapping.Properties != nil {
			resolved, errs := me.ResolvePropertyMappings(*fieldMapping.Properties, expressionEvaluator, expressionEvalCtx)
			mergeResolved(properties, "properties", optional, resolved, errs)
		}
	}

	// Required is processed last so its values win over optional ones for the same key.
	processFieldMapping(mapping.Output.Optional, true)
	processFieldMapping(mapping.Output.Required, false)

	var tagsList []string
	if len(tags) > 0 {
		tagsList = make([]string, 0, len(tags))
		for key, value := range tags {
			tagsList = append(tagsList, key+":"+value)
		}
		// Topology sync digests the serialized component, so the order must be stable.
		sort.Strings(tagsList)
	}

	var resourceDefinition *structpb.Struct
	var statusData *structpb.Struct

	// Process Required field mappings (priority: Required > Optional)
	if mapping.Output.Required != nil {
		if mapping.Output.Required.Configuration != nil {
			configVal := evalAnyExpr(mapping.Output.Required.Configuration, "required.configuration", false)
			if configVal != nil {
				resourceDefinition = toStructValue(configVal)
			}
		}
		if mapping.Output.Required.Status != nil {
			statusVal := evalAnyExpr(mapping.Output.Required.Status, "required.status", false)
			if statusVal != nil {
				statusData = toStructValue(statusVal)
			}
		}
	}

	// Process Optional field mappings (only if Required didn't set them)
	if mapping.Output.Optional != nil {
		if mapping.Output.Optional.Configuration != nil && resourceDefinition == nil {
			configVal := evalAnyExpr(mapping.Output.Optional.Configuration, "optional.configuration", true)
			if configVal != nil {
				resourceDefinition = toStructValue(configVal)
			}
		}
		if mapping.Output.Optional.Status != nil && statusData == nil {
			statusVal := evalAnyExpr(mapping.Output.Optional.Status, "optional.status", true)
			if statusVal != nil {
				statusData = toStructValue(statusVal)
			}
		}
	}

	result := topostreamv1.TopologyStreamComponent{
		ExternalId:         identifier,
		Identifiers:        allIdentifiers,
		Name:               evalStr(mapping.Output.Name, "name"),
		TypeName:           evalStr(mapping.Output.TypeName, "typeName"),
		ResourceDefinition: resourceDefinition,
		StatusData:         statusData,
		Tags:               tagsList,
	}
	if len(properties) > 0 {
		result.Properties = properties
	}
	if len(errsToReturn) > 0 {
		return nil, errsToReturn
	}
	return &result, nil
}

func (me *Mapper) ResolveTagMappings(
	mappings []settingsproto.OtelTagMapping,
	evaluator ExpressionEvaluator,
	evalCtx *ExpressionEvalContext,
) (map[string]string, []error) {
	decoded := make([]keyValueMappingOrError, len(mappings))
	for i, m := range mappings {
		decoded[i].mapping, decoded[i].err = me.decodeCached(m)
	}
	return me.resolveKeyValueMappings("OtelTagMapping", decoded, evaluator, evalCtx)
}

func (me *Mapper) ResolvePropertyMappings(
	mappings []settingsproto.OtelPropertyMapping,
	evaluator ExpressionEvaluator,
	evalCtx *ExpressionEvalContext,
) (map[string]string, []error) {
	decoded := make([]keyValueMappingOrError, len(mappings))
	for i, m := range mappings {
		decoded[i].mapping, decoded[i].err = me.decodeCached(m)
	}
	return me.resolveKeyValueMappings("OtelPropertyMapping", decoded, evaluator, evalCtx)
}

type keyValueMappingOrError struct {
	mapping KeyValueMapping
	err     error
}

func (me *Mapper) decodeCached(m keyValueMappingUnion) (KeyValueMapping, error) {
	raw, err := m.MarshalJSON()
	if err != nil {
		return KeyValueMapping{}, err
	}
	if decoded, ok := me.keyValueMappingCache.Get(string(raw)); ok {
		return decoded, nil
	}
	decoded, err := decodeKeyValueMapping(m)
	if err != nil {
		return KeyValueMapping{}, err
	}
	me.keyValueMappingCache.Add(string(raw), decoded)
	return decoded, nil
}

// resolveKeyValueMappings evaluates tag and property mappings; kind names the mapping type in errors.
func (me *Mapper) resolveKeyValueMappings(
	kind string,
	mappings []keyValueMappingOrError,
	evaluator ExpressionEvaluator,
	evalCtx *ExpressionEvalContext,
) (map[string]string, []error) {
	result := make(map[string]string)
	var errs []error

	for _, decoded := range mappings {
		if decoded.err != nil {
			errs = append(errs, fmt.Errorf("invalid %s: %w", kind, decoded.err))
			continue
		}
		m := decoded.mapping
		if !m.Entries {
			val, err := evaluator.EvalAnyExpression(m.Source, evalCtx)
			if err != nil {
				errs = append(errs,
					newCelEvaluationError("failed to evaluate %s source %q: %v", kind, m.Source.Expression, err))
				continue
			}
			// Same conversion as for entries, so both variants accept the same value types.
			strVal, stringifyErr := stringifyTagValue(val)
			if stringifyErr != nil {
				errs = append(errs,
					newCelEvaluationError("%s source %q is not a string: %v", kind, m.Source.Expression, stringifyErr))
				continue
			}
			result[m.Target] = strVal
			continue
		}

		resolvedMap, err := evaluator.EvalMapExpression(m.Source, evalCtx)
		if err != nil {
			errs = append(errs,
				newCelEvaluationError("failed to evaluate %s source %q: %v", kind, m.Source.Expression, err))
			continue
		}

		re := matchWholeKey
		if m.KeyPattern != nil {
			var ok bool
			re, ok = me.regexCache.Get(*m.KeyPattern)
			if !ok {
				re, err = regexp.Compile(*m.KeyPattern)
				if err != nil {
					errs = append(errs, fmt.Errorf("invalid %s regex pattern %q: %w", kind, *m.KeyPattern, err))
					continue
				}
				me.regexCache.Add(*m.KeyPattern, re)
			}
		}

		// Sorted so that when several source keys map to the same target, the same one wins every time.
		sourceKeys := make([]string, 0, len(resolvedMap))
		for key := range resolvedMap {
			sourceKeys = append(sourceKeys, key)
		}
		sort.Strings(sourceKeys)

		for _, key := range sourceKeys {
			// Use FindStringSubmatchIndex to avoid allocating strings for matches.
			matchIndexes := re.FindStringSubmatchIndex(key)
			if len(matchIndexes) == 0 {
				continue
			}

			strVal, stringifyErr := stringifyTagValue(resolvedMap[key])
			if stringifyErr != nil {
				errs = append(
					errs,
					newCelEvaluationError(
						"value for key %q in %s source %q is not a string: %v",
						key, kind, m.Source.Expression, stringifyErr,
					),
				)
				continue
			}

			targetKey := key
			if m.TargetTemplate != nil {
				// ExpandString accepts the "${1}" placeholders of the template as-is.
				targetKey = string(re.ExpandString(nil, *m.TargetTemplate, key, matchIndexes))
			}

			// Preserve existing (explicit) keys
			if _, exists := result[targetKey]; exists {
				continue
			}

			result[targetKey] = strVal
		}
	}

	return result, errs
}

// MapRelation creates and returns a TopologyStreamRelation based on the provided
// OtelRelationMapping, span, and variables.
func (me *Mapper) MapRelation(
	mapping *settingsproto.OtelRelationMapping,
	expressionEvaluator ExpressionEvaluator,
	expressionEvalCtx *ExpressionEvalContext,
) (*topostreamv1.TopologyStreamRelation, []error) {
	errors := make([]error, 0)

	evalStr := func(expr settingsproto.OtelStringExpression, field string) string {
		val, err := expressionEvaluator.EvalStringExpression(expr, expressionEvalCtx)
		errors = joinError(errors, err, field, false)
		return val
	}

	sourceID := evalStr(mapping.Output.SourceId, "sourceId")
	targetID := evalStr(mapping.Output.TargetId, "targetId")
	result := topostreamv1.TopologyStreamRelation{
		ExternalId:       sourceID + "-" + targetID,
		SourceIdentifier: sourceID,
		TargetIdentifier: targetID,
		Name:             "", // TODO the name should be nil
		TypeName:         evalStr(mapping.Output.TypeName, "typeName"),
		DependencyType:   toDependencyType(evalStr(mapping.Output.DependencyType, "dependencyType")),
		Tags:             nil,
	}

	if len(errors) > 0 {
		return nil, errors
	}
	return &result, nil
}

// toDependencyType maps the (CEL-produced) dependency type value from a relation mapping to the
// topology stream enum. Mappings emit the short name (e.g. "HIERARCHICAL"); "UNCLASSIFIED", empty
// and any unknown value collapse to UNSPECIFIED.
func toDependencyType(v string) topostreamv1.TopologyStreamRelationDependencyType {
	switch strings.ToUpper(strings.TrimSpace(v)) {
	case "HIERARCHICAL":
		return topostreamv1.TopologyStreamRelationDependencyType_TOPOLOGY_STREAM_RELATION_DEPENDENCY_TYPE_HIERARCHICAL
	case "CONNECTION":
		return topostreamv1.TopologyStreamRelationDependencyType_TOPOLOGY_STREAM_RELATION_DEPENDENCY_TYPE_CONNECTION
	default:
		return topostreamv1.TopologyStreamRelationDependencyType_TOPOLOGY_STREAM_RELATION_DEPENDENCY_TYPE_UNSPECIFIED
	}
}

// toStructValue converts a value (typically map[string]interface{}) to a protobuf Struct.
func toStructValue(val interface{}) *structpb.Struct {
	if val == nil {
		return nil
	}

	// CEL-created maps can contain nested CEL values, including pick/omit results.
	native, err := types.DefaultTypeAdapter.NativeToValue(val).ConvertToNative(types.JSONStructType)
	if err != nil {
		return nil
	}
	result, ok := native.(*structpb.Struct)
	if !ok {
		return nil
	}
	return result
}

// toNativeValue unwraps CEL values, such as lists and maps built in an expression, into Go values. Durations and
// timestamps become the text string() gives them.
func toNativeValue(value interface{}) (interface{}, error) {
	switch v := value.(type) {
	case time.Time:
		return timestampText(v), nil
	case time.Duration:
		return durationText(v), nil
	case ref.Val:
		inner := v.Value()
		if _, stillVal := inner.(ref.Val); stillVal {
			return inner, nil
		}
		return toNativeValue(inner)
	case []ref.Val:
		return toNativeList(len(v), func(i int) interface{} { return v[i] })
	case []interface{}:
		return toNativeList(len(v), func(i int) interface{} { return v[i] })
	case map[ref.Val]ref.Val:
		out := make(map[string]interface{}, len(v))
		for key, elem := range v {
			nativeKey, err := toNativeValue(key)
			if err != nil {
				return nil, err
			}
			keyText := fmt.Sprint(nativeKey)
			if _, duplicate := out[keyText]; duplicate {
				return nil, newCelEvaluationError("duplicate map key '%s' after converting keys to strings", keyText)
			}
			if out[keyText], err = toNativeValue(elem); err != nil {
				return nil, err
			}
		}
		return out, nil
	case map[string]interface{}:
		out := make(map[string]interface{}, len(v))
		for key, elem := range v {
			native, err := toNativeValue(elem)
			if err != nil {
				return nil, err
			}
			out[key] = native
		}
		return out, nil
	default:
		return value, nil
	}
}

func toNativeList(size int, elem func(int) interface{}) ([]interface{}, error) {
	out := make([]interface{}, size)
	for i := range out {
		native, err := toNativeValue(elem(i))
		if err != nil {
			return nil, err
		}
		out[i] = native
	}
	return out, nil
}

func stringifyTagValue(value interface{}) (string, error) {
	native, err := toNativeValue(value)
	if err != nil {
		return "", err
	}
	switch v := native.(type) {
	case string:
		return v, nil
	case fmt.Stringer:
		return v.String(), nil
	case int, int32, uint64, int64, float32, float64, bool:
		return fmt.Sprint(v), nil
	case []interface{}:
		parts := make([]string, 0, len(v))
		for _, elem := range v {
			parts = append(parts, fmt.Sprint(elem))
		}
		return strings.Join(parts, " "), nil
	case map[string]interface{}:
		bytes, err := json.Marshal(v)
		if err != nil {
			return "", newCelEvaluationError("failed to stringify map: %v", err)
		}
		return string(bytes), nil
	default:
		return "", newCelEvaluationError("value did not evaluate to string, got: %T", value)
	}
}

func joinError(errs []error, err error, field string, ignoreEvaluationErrors bool) []error {
	if err == nil {
		return errs
	}

	var celErr *CelEvaluationError
	if errors.As(err, &celErr) && ignoreEvaluationErrors {
		return errs
	}

	return append(errs, fmt.Errorf("%s: %w", field, err))
}
