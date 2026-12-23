//nolint:testpackage
package internal

import (
	"context"
	"testing"
	"time"

	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVarsAccessValidator(t *testing.T) {
	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	require.NoError(t, err)

	for _, expression := range []string{
		"vars.a == 'x'",
		"vars.?a.hasValue()",
		"vars['a'] == 'x'",
		"vars[?'a'].hasValue()",
		"'a' in vars",
		"has(vars.a)",
		"vars.a.b == 'x'",
	} {
		_, err := eval.GetBooleanExpressionAST(settingsproto.OtelBooleanExpression{Expression: expression})
		assert.NoError(t, err, expression)
	}

	for _, expression := range []string{
		"vars['a' + 'b'] == 'x'",
		"vars[?('a' + 'b')].hasValue()",
		"('a' + 'b') in vars",
		"size(vars) > 0",
		"vars.exists(k, k == 'a')",
		"pick(vars, ['a']) == {}",
	} {
		_, err := eval.GetBooleanExpressionAST(settingsproto.OtelBooleanExpression{Expression: expression})
		assert.ErrorContains(t, err, "vars can only be read by a literal name", expression)
	}
}
