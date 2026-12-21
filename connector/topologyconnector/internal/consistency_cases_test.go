//nolint:testpackage
package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type consistencyCase struct {
	Kind       string          `json:"kind"`
	Expression string          `json:"expression"`
	Result     json.RawMessage `json:"result"`
	Error      string          `json:"error"`
}

// Runs the cases shared with the platform; the case file describes how it is kept in sync.
func TestConsistencyCases(t *testing.T) {
	data, err := os.ReadFile("testdata/cel-consistency-cases.json")
	require.NoError(t, err)
	var file struct {
		Cases []consistencyCase `json:"cases"`
	}
	require.NoError(t, json.Unmarshal(data, &file))

	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	require.NoError(t, err)
	evalCtx := makeContext(false, false)

	for _, c := range file.Cases {
		t.Run(fmt.Sprintf("%s %s", c.Kind, c.Expression), func(t *testing.T) {
			evalResult, checkErr, evalErr := evalConsistencyCase(eval, c, &evalCtx)
			switch {
			case c.Error == "check":
				require.Error(t, checkErr)
			case c.Error == "eval":
				require.NoError(t, checkErr)
				require.Error(t, evalErr)
			case c.Result != nil:
				require.NoError(t, checkErr)
				require.NoError(t, evalErr)
				var expected any
				require.NoError(t, json.Unmarshal(c.Result, &expected))
				assert.Equal(t, expected, normalizeJSON(t, evalResult))
			default:
				t.Fatalf("invalid case: %+v", c)
			}
		})
	}
}

func evalConsistencyCase(eval *CelEvaluator, c consistencyCase, evalCtx *ExpressionEvalContext) (any, error, error) {
	switch c.Kind {
	case "string":
		expr := settingsproto.OtelStringExpression{Expression: c.Expression}
		if _, err := eval.GetStringExpressionAST(expr); err != nil {
			return nil, err, nil
		}
		result, err := eval.EvalStringExpression(expr, evalCtx)
		return result, nil, err
	case "map":
		expr := settingsproto.OtelAnyExpression{Expression: c.Expression}
		if _, err := eval.GetMapExpressionAST(expr); err != nil {
			return nil, err, nil
		}
		result, err := eval.EvalMapExpression(expr, evalCtx)
		return result, nil, err
	case "bool":
		expr := settingsproto.OtelBooleanExpression{Expression: c.Expression}
		if _, err := eval.GetBooleanExpressionAST(expr); err != nil {
			return nil, err, nil
		}
		result, err := eval.EvalBooleanExpression(expr, evalCtx)
		return result, nil, err
	default:
		return nil, fmt.Errorf("unknown kind %q", c.Kind), nil
	}
}

func normalizeJSON(t *testing.T, value any) any {
	t.Helper()
	data, err := json.Marshal(value)
	require.NoError(t, err)
	var normalized any
	require.NoError(t, json.Unmarshal(data, &normalized))
	return normalized
}
