package internal

import (
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/google/cel-go/interpreter"
)

// mapKeyString is the key rule for maps converted to string keys, at every nesting level.
func mapKeyString(key interface{}) (string, error) {
	if v, ok := key.(ref.Val); ok {
		key = v.Value()
	}
	text, err := stringify(key)
	if err != nil {
		return "", newCelEvaluationError("cannot convert map key of type '%T' to string", key)
	}
	return text, nil
}

// rejectDuplicateMapKeys fails map literals that repeat a key. cel-go keeps the last value, while the platform
// (cel-java) fails the evaluation.
func rejectDuplicateMapKeys(i interpreter.InterpretableV2) (interpreter.InterpretableV2, error) {
	ctor, ok := i.(interpreter.InterpretableConstructor)
	if !ok || ctor.Type() != types.MapType {
		return i, nil
	}
	initVals := ctor.InitVals()
	keys := make([]interpreter.InterpretableV2, 0, len(initVals)/2)
	for idx := 0; idx < len(initVals); idx += 2 {
		keys = append(keys, initVals[idx])
	}
	if len(keys) < 2 {
		return i, nil
	}
	return &uniqueKeyMap{InterpretableConstructor: ctor, keys: keys}, nil
}

type uniqueKeyMap struct {
	interpreter.InterpretableConstructor
	keys []interpreter.InterpretableV2
}

func (m *uniqueKeyMap) Eval(activation interpreter.Activation) ref.Val {
	return m.Exec(interpreter.AsFrame(activation))
}

func (m *uniqueKeyMap) Exec(frame *interpreter.ExecutionFrame) ref.Val {
	seen := make(map[ref.Val]struct{}, len(m.keys))
	for _, key := range m.keys {
		val := key.Exec(frame)
		if types.IsUnknownOrError(val) {
			break
		}
		if _, duplicate := seen[val]; duplicate {
			return types.NewErr("duplicate map key '%v'", val.Value())
		}
		seen[val] = struct{}{}
	}
	return m.InterpretableConstructor.Exec(frame)
}
