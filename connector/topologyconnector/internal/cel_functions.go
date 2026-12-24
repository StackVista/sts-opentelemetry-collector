package internal

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/google/cel-go/common/types/traits"
)

// The custom functions of every CEL context, implemented identically on the platform (CelFunctions.scala).

// celListToStringSet converts a CEL list value to a set of string keys.
// Returns a non-nil error ref.Val on failure (to be returned directly from CEL bindings).
func celListToStringSet(listVal ref.Val) (map[string]struct{}, ref.Val) {
	lister, ok := listVal.(traits.Lister)
	if !ok {
		return nil, types.WrapErr(fmt.Errorf("pick/omit: second argument must be a list, got %T", listVal))
	}
	keys := make(map[string]struct{})
	it := lister.Iterator()
	for it.HasNext() == types.True {
		elem := it.Next()
		s, ok := elem.(types.String)
		if !ok {
			return nil, types.WrapErr(fmt.Errorf("pick/omit: key list elements must be strings, got %T", elem))
		}
		keys[string(s)] = struct{}{}
	}
	return keys, nil
}

// stringKeyedMap returns the map argument of a custom function. Every key must be a string, also when only one is
// looked up, so a map with mixed key types fails the same way here as in cel-go's runtime type check. Only maps that
// can hold mixed keys, such as CEL map literals, are scanned.
func stringKeyedMap(function string, mapVal ref.Val) (traits.Mapper, ref.Val) {
	mapper, ok := mapVal.(traits.Mapper)
	if !ok {
		return nil, types.WrapErr(fmt.Errorf("%s: map argument must be a map, got %T", function, mapVal))
	}
	if native := reflect.TypeOf(mapper.Value()); native != nil && native.Kind() == reflect.Map &&
		native.Key().Kind() == reflect.String {
		return mapper, nil
	}
	it := mapper.Iterator()
	for it.HasNext() == types.True {
		if key := it.Next(); key.Type() != types.StringType {
			return nil, types.WrapErr(fmt.Errorf("%s: map keys must be strings, got %T", function, key))
		}
	}
	return mapper, nil
}

// celPickImpl implements the CEL pick(map, list) function.
// It returns a new map containing only the keys specified in the list.
// Keys absent from the map are silently ignored.
func celPickImpl(mapVal, listVal ref.Val) ref.Val {
	mapper, errVal := stringKeyedMap("pick", mapVal)
	if errVal != nil {
		return errVal
	}
	keys, errVal := celListToStringSet(listVal)
	if errVal != nil {
		return errVal
	}
	result := make(map[ref.Val]ref.Val, len(keys))
	for k := range keys {
		keyVal := types.String(k)
		if val, found := mapper.Find(keyVal); found {
			result[keyVal] = val
		}
		// absent keys are silently ignored
	}
	return types.DefaultTypeAdapter.NativeToValue(result)
}

// celOmitImpl implements the CEL omit(map, list) function.
// It returns a new map with the specified keys removed.
// Keys absent from the map are silently ignored.
func celOmitImpl(mapVal, listVal ref.Val) ref.Val {
	mapper, ok := mapVal.(traits.Mapper)
	if !ok {
		return types.WrapErr(fmt.Errorf("omit: first argument must be a map, got %T", mapVal))
	}
	omitSet, errVal := celListToStringSet(listVal)
	if errVal != nil {
		return errVal
	}
	result := make(map[ref.Val]ref.Val)
	it := mapper.Iterator()
	for it.HasNext() == types.True {
		keyVal := it.Next()
		s, ok := keyVal.(types.String)
		if !ok {
			return types.WrapErr(fmt.Errorf("omit: key must be a string, got %T", keyVal))
		}
		if _, shouldOmit := omitSet[string(s)]; !shouldOmit {
			val, _ := mapper.Find(keyVal)
			result[keyVal] = val
		}
	}
	return types.DefaultTypeAdapter.NativeToValue(result)
}

// celSelectPrefixImpl implements selectPrefix(map, prefix): the entries whose key starts with the prefix, with the
// prefix removed. A list value holds the values of a tag that occurs several times, so one-element lists are unwrapped
// and longer ones dropped; other values are kept as they are.
func celSelectPrefixImpl(mapVal, prefixVal ref.Val) ref.Val {
	mapper, ok := mapVal.(traits.Mapper)
	if !ok {
		return types.WrapErr(fmt.Errorf("selectPrefix: first argument must be a map, got %T", mapVal))
	}
	prefix, ok := prefixVal.(types.String)
	if !ok {
		return types.WrapErr(fmt.Errorf("selectPrefix: prefix must be a string, got %T", prefixVal))
	}
	result := make(map[ref.Val]ref.Val)
	it := mapper.Iterator()
	for it.HasNext() == types.True {
		keyVal := it.Next()
		key, ok := keyVal.(types.String)
		if !ok {
			return types.WrapErr(fmt.Errorf("selectPrefix: key must be a string, got %T", keyVal))
		}
		suffix, found := strings.CutPrefix(string(key), string(prefix))
		if !found {
			continue
		}
		val, _ := mapper.Find(keyVal)
		if lister, isList := val.(traits.Lister); isList {
			if lister.Size() != types.Int(1) {
				continue
			}
			val = lister.Get(types.Int(0))
		}
		result[types.String(suffix)] = val
	}
	return types.DefaultTypeAdapter.NativeToValue(result)
}

// tagValues returns the values of a tag key in a map of tag keys to their values; nil when the key is absent. The
// values must be strings.
func tagValues(tags traits.Mapper, keyVal ref.Val) (traits.Lister, ref.Val) {
	val, found := tags.Find(keyVal)
	if !found {
		return nil, nil
	}
	lister, ok := val.(traits.Lister)
	if !ok {
		return nil, types.WrapErr(fmt.Errorf("tags: values of %v must be a list, got %T", keyVal, val))
	}
	it := lister.Iterator()
	for it.HasNext() == types.True {
		if value := it.Next(); value.Type() != types.StringType {
			return nil, types.WrapErr(fmt.Errorf("tags: values of %v must be strings, got %T", keyVal, value))
		}
	}
	return lister, nil
}

// celTagsContainsImpl implements tags.contains('key:value'): whether the key has the value. The tag is split at its
// first ':'; a tag without one is never contained.
func celTagsContainsImpl(mapVal, tagVal ref.Val) ref.Val {
	tag, ok := tagVal.(types.String)
	if !ok {
		return types.WrapErr(fmt.Errorf("contains: tag must be a string, got %T", tagVal))
	}
	tags, errVal := stringKeyedMap("tags", mapVal)
	if errVal != nil {
		return errVal
	}
	key, value, found := strings.Cut(string(tag), ":")
	if !found {
		return types.False
	}
	values, errVal := tagValues(tags, types.String(key))
	if errVal != nil {
		return errVal
	}
	if values == nil {
		return types.False
	}
	return values.Contains(types.String(value))
}

// celTagsSingleValueImpl implements tags.singleValue('key'): the value of a key that has exactly one, otherwise ”.
func celTagsSingleValueImpl(mapVal, keyVal ref.Val) ref.Val {
	tags, errVal := stringKeyedMap("tags", mapVal)
	if errVal != nil {
		return errVal
	}
	values, errVal := tagValues(tags, keyVal)
	if errVal != nil {
		return errVal
	}
	if values == nil || values.Size() != types.Int(1) {
		return types.String("")
	}
	return values.Get(types.Int(0))
}

// celCustomFunctions returns CEL environment options that register the custom functions.
func celCustomFunctions() []cel.EnvOption {
	mapStringDyn := cel.MapType(cel.StringType, cel.DynType)
	listStringType := cel.ListType(cel.StringType)
	return []cel.EnvOption{
		cel.Function("pick",
			cel.Overload("pick_map_list",
				[]*cel.Type{mapStringDyn, listStringType}, mapStringDyn,
				cel.BinaryBinding(celPickImpl),
			),
		),
		cel.Function("omit",
			cel.Overload("omit_map_list",
				[]*cel.Type{mapStringDyn, listStringType}, mapStringDyn,
				cel.BinaryBinding(celOmitImpl),
			),
		),
		cel.Function("selectPrefix",
			cel.Overload("select_prefix",
				[]*cel.Type{mapStringDyn, cel.StringType}, mapStringDyn,
				cel.BinaryBinding(celSelectPrefixImpl),
			),
		),
		// map<string, dyn> on purpose, see tagFunctionReceiverValidator.
		cel.Function("contains",
			cel.MemberOverload("contains_tags",
				[]*cel.Type{mapStringDyn, cel.StringType}, cel.BoolType,
				cel.BinaryBinding(celTagsContainsImpl),
			),
		),
		cel.Function("singleValue",
			cel.MemberOverload("single_value_tags",
				[]*cel.Type{mapStringDyn, cel.StringType}, cel.StringType,
				cel.BinaryBinding(celTagsSingleValueImpl),
			),
		),
	}
}
