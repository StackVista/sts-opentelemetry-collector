//nolint:testpackage
package internal

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/metrics"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
)

func makeContext(includeSpan bool, includeDatapoint bool) ExpressionEvalContext {
	spanAttributes := map[string]any{
		"http.method":      "GET",
		"http.status_code": int64(200),
		"user.id":          "123",
		"retries":          "5",
		"sampled":          true,
		"pi":               3.14,
	}

	datapointAttributes := map[string]any{
		"http.method":      "GET",
		"http.status_code": int64(200),
		"user.id":          "123",
	}

	scopeAttributes := map[string]any{
		"otel.scope.name":    "io.opentelemetry.instrumentation.http",
		"otel.scope.Version": "1.2.3",
	}

	resourceAttributes := map[string]any{
		"service.name":   "cart-service",
		"cloud.provider": "aws",
		"env":            "dev",
		// slice attribute type
		"process.command_args": []any{"java", "-jar", "app.jar"},
		// map attribute type
		"deployment": map[string]any{
			"region": "eu-west-1",
			"env":    "prod",
		},
	}

	vars := map[string]any{
		"namespace":  "test",
		"attributes": "attrs",
	}

	evalCtx := ExpressionEvalContext{
		Scope:    NewScope("io.opentelemetry.instrumentation.http", "1.2.3", scopeAttributes),
		Resource: NewResource(resourceAttributes),
		Metric:   NewMetric("traces_service_graph_request_total", "description", "by"),
		Vars:     vars,
	}

	if includeSpan {
		evalCtx.Span = NewSpan("GET /checkout", "client", "ok", "", spanAttributes)
	}

	if includeDatapoint {
		evalCtx.Datapoint = NewDatapoint(datapointAttributes)
	}

	return evalCtx
}

func makeMeteredCacheSettings(size int, ttl time.Duration) metrics.MeteredCacheSettings {
	return metrics.MeteredCacheSettings{
		Size:              size,
		EnableMetrics:     false,
		TTL:               ttl,
		TelemetrySettings: componenttest.NewNopTelemetrySettings(),
	}
}

func TestEvalStringExpression(t *testing.T) {
	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	require.NoError(t, err)

	ctx := makeContext(true, true)

	tests := []struct {
		name        string
		expr        string
		expected    string
		errContains string
	}{
		{
			name:     "simple string",
			expr:     "'static string'",
			expected: "static string",
		},
		{
			name:     "simple string with quotes (CEL string literal)",
			expr:     "'static string'",
			expected: "static string",
		},
		{
			name:     "simple string with double quotes (CEL string literal)",
			expr:     `"static string"`,
			expected: "static string",
		},
		{
			name:        "empty string",
			expr:        "",
			errContains: "mismatched input",
		},
		{
			name:     "support resource Attributes",
			expr:     `resource.attributes["service.name"]`,
			expected: "cart-service",
		},
		{
			name:     "support Attributes access (with single quotes)",
			expr:     "resource.attributes['service.name']",
			expected: "cart-service",
		},
		{
			name:     "support nested Attributes access",
			expr:     "resource.attributes.env",
			expected: "dev",
		},
		{
			name:     "support span Attributes",
			expr:     `span.attributes["http.method"]`,
			expected: "GET",
		},
		{
			name:     "support metric fields",
			expr:     `metric.name`,
			expected: "traces_service_graph_request_total",
		},
		{
			name:     "support scope Attributes",
			expr:     `scope.attributes["otel.scope.name"]`,
			expected: "io.opentelemetry.instrumentation.http",
		},
		{
			name:     "support custom vars",
			expr:     `vars.namespace`,
			expected: "test",
		},
		{
			name:        "missing attribute key returns error",
			expr:        `resource.attributes["not-existing-attr"]`,
			errContains: "no such key",
		},
		{
			name:     "coerce int to string",
			expr:     `span.attributes["retries"]`,
			expected: "5",
		},
		{
			name:        "string type validation fails on boolean",
			expr:        `true`,
			errContains: "expected string type, got: bool, for expression 'true'",
		},
		{
			name:        "not coerce dynamic boolean to string",
			expr:        `span.attributes["sampled"]`,
			errContains: "cannot convert 'bool' to 'string'",
		},
		{
			name:        "string type validation fails on span object",
			expr:        `span`,
			errContains: "expected string type, got: map(string, dyn), for expression 'span'",
		},
		{
			name:        "evaluation fails on span attributes map",
			expr:        `span.attributes`,
			errContains: "cannot convert 'map[string]interface {}' to 'string'",
		},
		{
			name:     "support a variable named attributes",
			expr:     `vars.attributes`,
			expected: "attrs",
		},
		{
			name:     "support string concatenation with vars",
			expr:     `"service-" + resource.attributes["env"]`,
			expected: "service-dev",
		},
		{
			name:     "support string concatenation with resource Attributes",
			expr:     `"ns-" + resource.attributes["service.name"]`,
			expected: "ns-cart-service",
		},
		{
			name:     "multiple concatenations at once",
			expr:     `"ns-" + resource.attributes["service.name"] + "-" + vars.namespace + "-" + (resource.attributes["service.name"].matches(R'cart-.*') ? 'cart' : 'not-cart') + "-end"`,
			expected: "ns-cart-service-test-cart-end",
		},
		{
			name:     "concatenation at start and end of expression",
			expr:     `vars.namespace + "/" + resource.attributes["service.name"]`,
			expected: "test/cart-service",
		},
		{
			name:     "another complex expression",
			expr:     `resource.attributes["service.name"].matches(R'cart-.*') ? ( span.attributes["http.status_code"] < 400 ? 'good-cart' : 'bad-cart' ) : 'not-cart'`,
			expected: "good-cart",
		},
		{
			name:     "support key existence checks",
			expr:     `'service.name' in resource.attributes ? 'yes' : 'no'`,
			expected: "yes",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := eval.EvalStringExpression(
				settingsproto.OtelStringExpression{Expression: tt.expr},
				&ctx,
			)

			if tt.errContains != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errContains)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestEvalBooleanExpression(t *testing.T) {
	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	require.NoError(t, err)

	ctx := makeContext(true, true)

	tests := []struct {
		name                string
		expr                string
		expected            bool
		expectErrorContains string
	}{
		{
			name:     "simple true condition",
			expr:     `resource.attributes["cloud.provider"] == "aws"`,
			expected: true,
		},
		{
			name:     "simple false condition",
			expr:     `resource.attributes["cloud.provider"] == "gcp"`,
			expected: false,
		},
		{
			name:     "complex boolean expression with AND",
			expr:     `resource.attributes["cloud.provider"] == "aws" && span.attributes["http.method"] == "GET"`,
			expected: true,
		},
		{
			name:     "complex boolean expression with OR",
			expr:     `resource.attributes["cloud.provider"] == "gcp" || span.attributes["http.method"] == "GET"`,
			expected: true,
		},
		{
			name:     "boolean literal",
			expr:     "true",
			expected: true,
		},
		{
			name:     "boolean literal",
			expr:     `false`,
			expected: false,
		},
		{
			name:                "missing attribute key returns error",
			expr:                `resource.attributes["not-existing-attr"]`,
			expectErrorContains: "no such key",
		},
		{
			name:                "type mismatch returns error",
			expr:                `span.attributes["retries"]`, // int but expected boolean, cannot be recognized by type check because type of expression is Dyn
			expectErrorContains: "condition did not evaluate to boolean",
		},
		{
			name:                "bool type validation fails on span object",
			expr:                `span`, // object, not string
			expectErrorContains: "expected bool type, got: map(string, dyn), for expression 'span'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := eval.EvalBooleanExpression(
				settingsproto.OtelBooleanExpression{Expression: tt.expr},
				&ctx,
			)

			if tt.expectErrorContains != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.expectErrorContains)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestEvalOptionalStringExpression(t *testing.T) {
	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	require.NoError(t, err)

	ctx := makeContext(true, true)

	tests := []struct {
		name     string
		expr     *settingsproto.OtelStringExpression
		expected *string
	}{
		{
			name:     "nil expression returns nil",
			expr:     nil,
			expected: nil,
		},
		{
			name:     "non-nil expression returns string",
			expr:     &settingsproto.OtelStringExpression{Expression: "'static-string'"},
			expected: ptr("static-string"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := eval.EvalOptionalStringExpression(tt.expr, &ctx)
			require.NoError(t, err)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestEvalMapExpression(t *testing.T) {
	ctx := makeContext(true, true)
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))

	tests := []struct {
		name        string
		expr        settingsproto.OtelAnyExpression
		want        map[string]any
		expectError string
	}{
		{
			name: "pure map reference span.attributes",
			expr: settingsproto.OtelAnyExpression{Expression: "span.attributes"},
			want: map[string]any{
				"http.method":      "GET",
				"http.status_code": int64(200),
				"retries":          "5",
				"user.id":          "123",
				"pi":               3.14,
				"sampled":          true,
			},
		},
		{
			name: "pure map reference resource.attributes",
			expr: settingsproto.OtelAnyExpression{Expression: "resource.attributes"},
			want: map[string]any{
				"cloud.provider": "aws",
				"service.name":   "cart-service",
				"env":            "dev",
				"deployment": map[string]any{
					"env":    "prod",
					"region": "eu-west-1",
				},
				"process.command_args": []interface{}{"java", "-jar", "app.jar"},
			},
		},
		{
			name: "pure map reference scope.attributes",
			expr: settingsproto.OtelAnyExpression{Expression: "scope.attributes"},
			want: map[string]any{
				"otel.scope.name":    "io.opentelemetry.instrumentation.http",
				"otel.scope.Version": "1.2.3",
			},
		},
		{
			name: "Map literal",
			expr: settingsproto.OtelAnyExpression{Expression: "{'key': 'value'}"},
			want: map[string]any{
				"key": "value",
			},
		},
		{
			name:        "unsupported type returns error",
			expr:        settingsproto.OtelAnyExpression{Expression: `'test'`},
			expectError: `expected map type, got: string, for expression ''test''`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := eval.EvalMapExpression(tt.expr, &ctx)

			if tt.expectError != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.expectError)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

// TestEvalStringExpression covers already much of the functionality, so here we focus on the differences.
func TestEvalAnyExpression(t *testing.T) {
	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	require.NoError(t, err)

	ctx := makeContext(true, true)

	tests := []struct {
		name        string
		expr        string
		expected    any
		errContains string
	}{
		{
			name:     "simple string",
			expr:     "'static string'",
			expected: "static string",
		},
		{
			name:     "support array attribute",
			expr:     `resource.attributes["process.command_args"]`,
			expected: []any{"java", "-jar", "app.jar"},
		},
		{
			name: "support map attribute",
			expr: `resource.attributes["deployment"]`,
			expected: map[string]any{
				"env":    "prod",
				"region": "eu-west-1",
			},
		},
		{
			name:     "support int Attributes",
			expr:     `span.attributes["http.status_code"]`,
			expected: int64(200),
		},
		{
			name:     "support boolean Attributes",
			expr:     `span.attributes["sampled"]`,
			expected: true,
		},
		{
			name:     "support doubles",
			expr:     `span.attributes["pi"]`,
			expected: 3.14,
		},
		{
			name:     "support int literal",
			expr:     "42",
			expected: int64(42),
		},
		{
			name:     "support double literal",
			expr:     "3.14",
			expected: 3.14,
		},
		{
			name:     "support bool literal",
			expr:     "true",
			expected: true,
		},
		{
			name:     "support slice literal",
			expr:     "['foo', 'bar']",
			expected: []ref.Val{types.String("foo"), types.String("bar")},
		},
		{
			name: "support map literal",
			expr: "{'foo': 'bar'}",
			expected: map[ref.Val]ref.Val{
				types.String("foo"): types.String("bar"),
			},
		},
		{
			name:        "missing attribute key returns error",
			expr:        `resource.attributes["not-existing-attr"]`,
			errContains: "no such key",
		},
		{
			name:     "support string concatenation",
			expr:     `"service-" + resource.attributes["env"]`,
			expected: "service-dev",
		},
		{
			name:     "complex string concatenation",
			expr:     `"ns-" + resource.attributes["service.name"] + "-" + vars.namespace`,
			expected: "ns-cart-service-test",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := eval.EvalAnyExpression(
				settingsproto.OtelAnyExpression{Expression: tt.expr},
				&ctx,
			)

			if tt.errContains != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errContains)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestBoolEvalTypeMismatch(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	ctx := makeContext(false, false)

	// String expression but evaluated with boolean
	_, err := eval.EvalBooleanExpression(settingsproto.OtelBooleanExpression{Expression: `resource.attributes["cloud.provider"]`}, &ctx)
	require.Error(t, err)
}

func TestStringEvalTypeMismatch(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	ctx := makeContext(false, false)

	// Bool expression but evaluated with string
	_, err := eval.EvalStringExpression(settingsproto.OtelStringExpression{Expression: `resource.attributes["cloud.provider"] == "aws"`}, &ctx)
	require.Error(t, err)
}

func TestNoDatapointError(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	ctx := makeContext(false, false)

	_, err := eval.EvalStringExpression(settingsproto.OtelStringExpression{Expression: `datapoint.attributes["http.method"]`}, &ctx)
	assert.Equal(t, err.Error(), "no such attribute(s): datapoint")
}

func TestNoSpanError(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	ctx := makeContext(false, false)

	_, err := eval.EvalStringExpression(settingsproto.OtelStringExpression{Expression: `span.attributes["http.method"]`}, &ctx)
	assert.Equal(t, err.Error(), "no such attribute(s): span")
}

func TestCelEvaluator_GetStringExpressionAST_UnquotedLiteralIsError(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))

	_, err := eval.GetStringExpressionAST(settingsproto.OtelStringExpression{Expression: `hello`})
	require.Error(t, err)
	require.Contains(t, err.Error(), "undeclared reference to 'hello'")
}

func TestCelEvaluator_GetStringExpressionAST_QuotedLiteral(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))

	res, err := eval.GetStringExpressionAST(settingsproto.OtelStringExpression{Expression: `'hello'`})
	require.NoError(t, err)
	require.NotNil(t, res.CheckedAST)
}

func TestAstCacheReuse(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))

	expr := settingsproto.OtelBooleanExpression{Expression: `span.attributes["retries"] == 2`}

	_, err := eval.GetBooleanExpressionAST(expr)
	require.NoError(t, err)
	require.Equal(t, 1, eval.cacheSize()) // compiled once

	_, err = eval.GetBooleanExpressionAST(expr)
	require.NoError(t, err)
	require.Equal(t, 1, eval.cacheSize()) // still one entry

	// different expression should increase cache size
	other := settingsproto.OtelBooleanExpression{Expression: `span.attributes["retries"] == 10`}
	_, err = eval.GetBooleanExpressionAST(other)
	require.NoError(t, err)
	require.Equal(t, 2, eval.cacheSize())
}

func TestEvalCacheReuse(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	ctx := makeContext(true, false)

	expr := settingsproto.OtelBooleanExpression{Expression: `span.attributes["retries"] == 2`}

	_, err := eval.EvalBooleanExpression(expr, &ctx)
	require.NoError(t, err)
	require.Equal(t, 1, eval.cacheSize()) // compiled once

	_, err = eval.EvalBooleanExpression(expr, &ctx)
	require.NoError(t, err)
	require.Equal(t, 1, eval.cacheSize()) // still one entry

	// different expression should increase cache size
	other := settingsproto.OtelBooleanExpression{Expression: `span.attributes["retries"] == 10`}
	_, err = eval.EvalBooleanExpression(other, &ctx)
	require.NoError(t, err)
	require.Equal(t, 2, eval.cacheSize())
}

func TestEvalCacheEvictionBySize(t *testing.T) {
	// very small cache to force eviction
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(2, 1*time.Minute))
	ctx := makeContext(true, true)

	exprs := []settingsproto.OtelBooleanExpression{
		{Expression: `span.attributes["retries"] == 1`},
		{Expression: `span.attributes["retries"] == 2`},
		{Expression: `span.attributes["retries"] == 3`}, // this should evict one of the earlier ones
	}

	for _, e := range exprs {
		_, err := eval.EvalBooleanExpression(e, &ctx)
		require.NoError(t, err)
	}

	require.Equal(t, 2, eval.cacheSize()) // capped by size
}

func TestEvalCacheExpiryByTTL(t *testing.T) {
	// short CacheTTL so entries expire quickly
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 200*time.Millisecond))
	ctx := makeContext(true, true)

	expr := settingsproto.OtelBooleanExpression{Expression: `span.attributes["http.method"] == "GET"`}

	_, err := eval.EvalBooleanExpression(expr, &ctx)
	require.NoError(t, err)
	require.Equal(t, 1, eval.cacheSize()) // compiled once

	// wait until the CacheTTL expires
	time.Sleep(300 * time.Millisecond)

	_, err = eval.EvalBooleanExpression(expr, &ctx)
	require.NoError(t, err)
	require.Equal(t, 1, eval.cacheSize()) // still 1, but it was recompiled after expiry
}

func makeLogContext() ExpressionEvalContext {
	logBodyMap := map[string]any{
		"metadata":      map[string]any{"name": "my-pod", "namespace": "default"},
		"spec":          map[string]any{"replicas": int64(3)},
		"status":        map[string]any{"phase": "Running"},
		"managedFields": []any{"field1", "field2"},
	}
	log := NewLog("test-log", logBodyMap, map[string]any{"app": "test"})
	return ExpressionEvalContext{
		Scope:    NewScope("test-scope", "1.0", map[string]any{}),
		Resource: NewResource(map[string]any{"service.name": "test-svc"}),
		Log:      log,
		Vars:     map[string]any{},
	}
}

func TestEvalStringExpression_TypeConversionWithDynamicTypes(t *testing.T) {
	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	require.NoError(t, err)

	ctx := makeContext(true, true)

	tests := []struct {
		name        string
		expr        string
		expected    string
		errContains string
	}{
		{
			name:     "string attribute with bracket notation",
			expr:     `"prefix:" + span.attributes["http.method"]`,
			expected: "prefix:GET",
		},
		{
			name:     "string attribute with dot notation",
			expr:     `"prefix:" + resource.attributes.env`,
			expected: "prefix:dev",
		},
		{
			name:        "int attribute fails without cast (bracket notation requires OptionalTypes)",
			expr:        `"status:" + span.attributes["http.status_code"]`,
			errContains: "no such overload",
		},
		{
			name:     "int attribute with string() cast (bracket notation)",
			expr:     `"status:" + string(span.attributes["http.status_code"])`,
			expected: "status:200",
		},
		{
			name:     "int attribute with string(int()) double cast (explicit type)",
			expr:     `"status:" + string(int(span.attributes["http.status_code"]))`,
			expected: "status:200",
		},
		{
			name:     "float attribute with string() cast (bracket notation)",
			expr:     `"pi=" + string(span.attributes["pi"])`,
			expected: "pi=3.14",
		},
		{
			name:     "boolean attribute with string() cast (bracket notation)",
			expr:     `"sampled=" + string(span.attributes["sampled"])`,
			expected: "sampled=true",
		},
		{
			name:     "concatenate multiple types (string, int, float, bool)",
			expr:     `resource.attributes["service.name"] + ":" + string(span.attributes["http.status_code"]) + ":" + string(span.attributes["pi"]) + ":" + string(span.attributes["sampled"])`,
			expected: "cart-service:200:3.14:true",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := eval.EvalStringExpression(
				settingsproto.OtelStringExpression{Expression: tt.expr},
				&ctx,
			)

			if tt.errContains != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errContains)
				return
			}

			require.NoError(t, err, "expression: %s", tt.expr)
			require.Equal(t, tt.expected, result, "expression: %s", tt.expr)
		})
	}
}

func TestEvalMapExpression_PickOmit(t *testing.T) {
	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	require.NoError(t, err)

	logCtx := makeLogContext()

	tests := []struct {
		name        string
		expr        string
		want        map[string]any
		expectError string
	}{
		{
			name: "pick: returns only specified keys that are present",
			expr: "pick(log.body, ['metadata', 'spec'])",
			want: map[string]any{
				"metadata": map[string]any{"name": "my-pod", "namespace": "default"},
				"spec":     map[string]any{"replicas": int64(3)},
			},
		},
		{
			name: "pick: silently ignores absent keys",
			expr: "pick(log.body, ['metadata', 'nonexistent'])",
			want: map[string]any{
				"metadata": map[string]any{"name": "my-pod", "namespace": "default"},
			},
		},
		{
			name: "pick: empty key list returns empty map",
			expr: "pick(log.body, [])",
			want: map[string]any{},
		},
		{
			name: "pick: all-absent keys returns empty map",
			expr: "pick(log.body, ['foo', 'bar'])",
			want: map[string]any{},
		},
		{
			name: "omit: removes specified keys",
			expr: "omit(log.body, ['status', 'managedFields'])",
			want: map[string]any{
				"metadata": map[string]any{"name": "my-pod", "namespace": "default"},
				"spec":     map[string]any{"replicas": int64(3)},
			},
		},
		{
			name: "omit: absent keys leave the map unchanged",
			expr: "omit(log.body, ['nonexistent'])",
			want: map[string]any{
				"metadata":      map[string]any{"name": "my-pod", "namespace": "default"},
				"spec":          map[string]any{"replicas": int64(3)},
				"status":        map[string]any{"phase": "Running"},
				"managedFields": []any{"field1", "field2"},
			},
		},
		{
			name: "omit: empty key list returns full map",
			expr: "omit(log.body, [])",
			want: map[string]any{
				"metadata":      map[string]any{"name": "my-pod", "namespace": "default"},
				"spec":          map[string]any{"replicas": int64(3)},
				"status":        map[string]any{"phase": "Running"},
				"managedFields": []any{"field1", "field2"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := eval.EvalMapExpression(
				settingsproto.OtelAnyExpression{Expression: tt.expr},
				&logCtx,
			)

			if tt.expectError != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.expectError)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestOptionalVariables(t *testing.T) {
	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	require.NoError(t, err)
	ctx := makeContext(false, false)
	vars, errs := EvalVariables(eval, &ctx, &[]settingsproto.OtelVariableMapping{
		{Name: "svc", Value: settingsproto.OtelAnyExpression{Expression: "optional.of('api')"}},
		{Name: "missing", Value: settingsproto.OtelAnyExpression{Expression: "resource.attributes[?'not.there']"}},
		{Name: "name", Value: settingsproto.OtelAnyExpression{Expression: "resource.attributes['service.name']"}},
	})
	require.Empty(t, errs)
	ctx.Vars = vars

	for expr, want := range map[string]string{
		"vars.svc.orValue('missing')":            "api",
		"vars.missing.orValue('default')":        "default",
		"vars.name":                              "cart-service",
		"'urn:' + vars.?name.orValue('missing')": "urn:cart-service",
	} {
		got, err := eval.EvalStringExpression(settingsproto.OtelStringExpression{Expression: expr}, &ctx)
		require.NoError(t, err, expr)
		assert.Equal(t, want, got, expr)
	}

	_, err = eval.EvalStringExpression(settingsproto.OtelStringExpression{Expression: "vars.svc"}, &ctx)
	require.ErrorContains(t, err, "got an optional")
	_, err = eval.EvalMapExpression(settingsproto.OtelAnyExpression{Expression: "vars.missing"}, &ctx)
	require.ErrorContains(t, err, "got an optional")
	_, err = eval.EvalBooleanExpression(settingsproto.OtelBooleanExpression{Expression: "vars.svc"}, &ctx)
	require.ErrorContains(t, err, "got an optional")
}

// cel-go matches a dyn receiver against a declared map type by sampling one entry, so mixed values must not change
// which overload is chosen.
func TestTagFunctionsOnMixedMaps(t *testing.T) {
	eval, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(1000, 30*time.Second))
	require.NoError(t, err)
	ctx := makeContext(false, false)
	for i := range 50 {
		contains := fmt.Sprintf("dyn({'k': ['a'], 'other': 42, 'x%d': {}}).contains('k:a')", i)
		found, err := eval.EvalBooleanExpression(settingsproto.OtelBooleanExpression{Expression: contains}, &ctx)
		require.NoError(t, err, contains)
		assert.True(t, found, contains)

		singleValue := fmt.Sprintf("dyn({'k': ['a'], 'other': 42, 'x%d': {}}).singleValue('k')", i)
		value, err := eval.EvalStringExpression(settingsproto.OtelStringExpression{Expression: singleValue}, &ctx)
		require.NoError(t, err, singleValue)
		assert.Equal(t, "a", value, singleValue)
	}
}
