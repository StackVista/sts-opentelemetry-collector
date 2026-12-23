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
		"['a'].exists(x, size(.vars) > 0)",
	} {
		_, err := eval.GetBooleanExpressionAST(settingsproto.OtelBooleanExpression{Expression: expression})
		assert.ErrorContains(t, err, "vars can only be read by a literal name", expression)
	}
}

func TestMacroVariableValidator(t *testing.T) {
	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	require.NoError(t, err)

	for _, expression := range []string{
		"resource.attributes.exists(k, k == 'a')",
		"['a'].map(x, .vars.a)[0] == 'x'",
		"{'a': 1}.?a.optMap(v, v + 1).hasValue()",
	} {
		_, err := eval.GetBooleanExpressionAST(settingsproto.OtelBooleanExpression{Expression: expression})
		assert.NoError(t, err, expression)
	}

	for _, expression := range []string{
		"['a'].map(vars, .vars.serverName)[0] == 'x'",
		"[['ok']].map(scope, scope[0])[0] == 'ok'",
		"{'a': 1}.?a.optMap(resource, resource + 1).hasValue()",
		"[1].exists(span, true)",
	} {
		_, err := eval.GetBooleanExpressionAST(settingsproto.OtelBooleanExpression{Expression: expression})
		assert.ErrorContains(t, err, "is a variable of this context and cannot name a macro variable", expression)
	}
}
