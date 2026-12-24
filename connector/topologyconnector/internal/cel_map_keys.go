package internal

import (
	"github.com/google/cel-go/cel"
	celast "github.com/google/cel-go/common/ast"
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

// rejectDuplicateMapKeys fails map literals that repeat a key, as the platform (cel-java) does, where cel-go keeps the
// last value. As in cel-java, a key fails when an earlier included entry has it, and an absent optional entry is not
// included.
func rejectDuplicateMapKeys(checked *cel.Ast) cel.ProgramOption {
	optionalEntries := map[int64][]bool{}
	celast.PreOrderVisit(checked.NativeRep().Expr(), celast.NewExprVisitor(func(e celast.Expr) {
		if e.Kind() != celast.MapKind {
			return
		}
		entries := e.AsMap().Entries()
		optional := make([]bool, len(entries))
		for idx, entry := range entries {
			optional[idx] = entry.AsMapEntry().IsOptional()
		}
		optionalEntries[e.ID()] = optional
	}))
	return cel.CustomDecoratorV2(func(i interpreter.InterpretableV2) (interpreter.InterpretableV2, error) {
		ctor, ok := i.(interpreter.InterpretableConstructor)
		if !ok || ctor.Type() != types.MapType || len(ctor.InitVals()) < 4 {
			return i, nil
		}
		return &uniqueKeyMap{InterpretableConstructor: ctor, optional: optionalEntries[i.ID()]}, nil
	})
}

type uniqueKeyMap struct {
	interpreter.InterpretableConstructor
	optional []bool
}

func (m *uniqueKeyMap) Eval(activation interpreter.Activation) ref.Val {
	return m.Exec(interpreter.AsFrame(activation))
}

func (m *uniqueKeyMap) Exec(frame *interpreter.ExecutionFrame) ref.Val {
	initVals := m.InitVals()
	included := make(map[ref.Val]struct{}, len(initVals)/2)
	for idx := 0; idx < len(initVals); idx += 2 {
		key := initVals[idx].Exec(frame)
		if types.IsUnknownOrError(key) {
			break
		}
		if _, duplicate := included[key]; duplicate {
			return types.NewErr("duplicate map key '%v'", key.Value())
		}
		if entry := idx / 2; entry < len(m.optional) && m.optional[entry] {
			val, isOptional := initVals[idx+1].Exec(frame).(*types.Optional)
			if !isOptional {
				break
			}
			if !val.HasValue() {
				continue
			}
		}
		included[key] = struct{}{}
	}
	return m.InterpretableConstructor.Exec(frame)
}
