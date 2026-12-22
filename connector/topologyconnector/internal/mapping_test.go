//nolint:testpackage
package internal

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"testing"
	"time"

	topostreamv1 "github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/generated/topostream/topo_stream.v1"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestMappingSpan_MapComponent(t *testing.T) {
	spanEvalContext := &ExpressionEvalContext{
		Span: NewSpan("name", "client", "ok", "", map[string]any{
			"kind":     "licence",
			"amount":   1000,
			"priority": "urgent",
			"env.name": "prod",
		}),
		Scope: NewScope("kamon", "version", map[string]any{
			"name": "kamon",
		}),
		Resource: NewResource(map[string]any{
			"name":              "microservice",
			"service.name":      "billing",
			"service.namespace": "billing-ns",
		}),
	}
	//nolint:govet
	tests := []struct {
		name        string
		mapping     *settingsproto.OtelComponentMapping
		evalContext *ExpressionEvalContext
		vars        map[string]any
		want        *topostreamv1.TopologyStreamComponent
		expectErr   []error
	}{
		{
			name: "valid mapping with all required fields and Configuration/Status fields",
			mapping: &settingsproto.OtelComponentMapping{
				Output: settingsproto.OtelComponentMappingOutput{
					Identifier: strExpr(`resource.attributes["service.name"]`),
					Name:       strExpr("resource.attributes['service.name']"),
					TypeName:   strExpr("'service'"),
					Optional: &settingsproto.OtelComponentMappingFieldMapping{
						Tags: &[]settingsproto.OtelTagMapping{
							settingsproto.NewValueTagMapping(anyExpr("span.attributes['priority']"), "priority"),
							settingsproto.NewValueTagMapping(anyExpr("scope.attributes['name']"), "scopeName"),
							settingsproto.NewValueTagMapping(anyExpr("resource.attributes['name']"), "resourceName"),
						},
					},
					Required: &settingsproto.OtelComponentMappingFieldMapping{
						Configuration: ptr(anyExpr("omit(span.attributes, ['priority'])")),
						Status:        ptr(anyExpr("pick(span.attributes, ['priority', 'kind'])")),
						Tags: &[]settingsproto.OtelTagMapping{
							settingsproto.NewValueTagMapping(anyExpr("span.attributes['kind']"), "kind"),
							settingsproto.NewValueTagMapping(anyExpr("span.attributes['amount']"), "amount"),
						},
					},
				},
			},
			evalContext: spanEvalContext,
			vars: map[string]any{
				"namespace": "payments_ns",
			},
			want: &topostreamv1.TopologyStreamComponent{
				ExternalId:  "billing",
				Identifiers: []string{"billing"},
				Name:        "billing",
				TypeName:    "service",
				Tags:        []string{"priority:urgent", "kind:licence", "amount:1000", "scopeName:kamon", "resourceName:microservice"},
				ResourceDefinition: &structpb.Struct{
					Fields: map[string]*structpb.Value{
						"kind":     structpb.NewStringValue("licence"),
						"amount":   structpb.NewNumberValue(1000),
						"env.name": structpb.NewStringValue("prod"),
					},
				},
				StatusData: &structpb.Struct{
					Fields: map[string]*structpb.Value{
						"priority": structpb.NewStringValue("urgent"),
						"kind":     structpb.NewStringValue("licence"),
					},
				},
			},
			expectErr: nil,
		},
		{
			name: "property mappings are emitted as properties, not tags",
			mapping: &settingsproto.OtelComponentMapping{
				Output: settingsproto.OtelComponentMappingOutput{
					Identifier: strExpr(`resource.attributes["service.name"]`),
					Name:       strExpr("resource.attributes['service.name']"),
					TypeName:   strExpr("'service'"),
					Optional: &settingsproto.OtelComponentMappingFieldMapping{
						Properties: &[]settingsproto.OtelPropertyMapping{
							settingsproto.NewValuePropertyMapping(anyExpr("span.attributes['priority']"), "kind"),
							settingsproto.NewValuePropertyMapping(anyExpr(`span.attributes["non-existing-attr"]`), "missing"),
						},
					},
					Required: &settingsproto.OtelComponentMappingFieldMapping{
						Tags: &[]settingsproto.OtelTagMapping{
							settingsproto.NewValueTagMapping(anyExpr("span.attributes['priority']"), "priority"),
						},
						Properties: &[]settingsproto.OtelPropertyMapping{
							settingsproto.NewValuePropertyMapping(anyExpr("span.attributes['kind']"), "kind"),
							settingsproto.NewEntriesPropertyMapping(anyExpr("resource.attributes"), ptr(`^service\.(.*)$`), ptr("service_${1}")),
						},
					},
				},
			},
			evalContext: spanEvalContext,
			vars:        map[string]any{},
			want: &topostreamv1.TopologyStreamComponent{
				ExternalId:  "billing",
				Identifiers: []string{"billing"},
				Name:        "billing",
				TypeName:    "service",
				Tags:        []string{"priority:urgent"},
				Properties: map[string]string{
					"kind":              "licence",
					"service_name":      "billing",
					"service_namespace": "billing-ns",
				},
			},
			expectErr: nil,
		},
		{
			name: "invalid required property mapping produces an error",
			mapping: &settingsproto.OtelComponentMapping{
				Output: settingsproto.OtelComponentMappingOutput{
					Identifier: strExpr(`resource.attributes["service.name"]`),
					Name:       strExpr("resource.attributes['service.name']"),
					TypeName:   strExpr("'service'"),
					Required: &settingsproto.OtelComponentMappingFieldMapping{
						Properties: &[]settingsproto.OtelPropertyMapping{
							settingsproto.NewValuePropertyMapping(anyExpr(`span.attributes["non-existing-attr"]`), "missing"),
						},
					},
				},
			},
			evalContext: spanEvalContext,
			vars:        map[string]any{},
			want:        nil,
			expectErr: []error{
				errors.New(`properties: failed to evaluate OtelPropertyMapping source "span.attributes[\"non-existing-attr\"]": no such key: non-existing-attr`),
			},
		},
		{
			name: "valid mapping with minimal set of properties",
			mapping: &settingsproto.OtelComponentMapping{
				Output: settingsproto.OtelComponentMappingOutput{
					Identifier: strExpr(`resource.attributes["service.name"]`),
					Name:       strExpr(`resource.attributes["service.name"]`),
					TypeName:   strExpr("'service'"),
				},
			},
			evalContext: spanEvalContext,
			vars:        map[string]any{},
			want: &topostreamv1.TopologyStreamComponent{
				ExternalId:  "billing",
				Identifiers: []string{"billing"},
				Name:        "billing",
				TypeName:    "service",
				Tags:        nil,
			},
			expectErr: nil,
		},
		{
			name: "missing required fields",
			mapping: &settingsproto.OtelComponentMapping{
				Output: settingsproto.OtelComponentMappingOutput{
					Identifier: strExpr(`resource.attributes["service.name"]`),
					Name:       strExpr(`span.attributes["non-existing-attr"]`),
					TypeName:   strExpr(`'service'`),
					Optional: &settingsproto.OtelComponentMappingFieldMapping{
						Tags: &[]settingsproto.OtelTagMapping{
							settingsproto.NewValueTagMapping(anyExpr("span.attributes['priority']"), "priority"),
						},
					},
					Required: &settingsproto.OtelComponentMappingFieldMapping{
						Tags: &[]settingsproto.OtelTagMapping{
							settingsproto.NewValueTagMapping(anyExpr("span.attributes['kind']"), "kind"),
							settingsproto.NewValueTagMapping(anyExpr("span.attributes['amount']"), "amount"),
						},
					},
				},
			},
			evalContext: spanEvalContext,
			vars: map[string]any{
				"namespace": "payments_ns",
			},
			want:      nil,
			expectErr: []error{errors.New("name: no such key: non-existing-attr")},
		},
		{
			name: "missing optional fields are ok",
			mapping: &settingsproto.OtelComponentMapping{
				Output: settingsproto.OtelComponentMappingOutput{
					Identifier: strExpr(`resource.attributes["service.name"]`),
					Name:       strExpr(`resource.attributes["service.name"]`),
					TypeName:   strExpr(`'service'`),
					Optional: &settingsproto.OtelComponentMappingFieldMapping{
						AdditionalIdentifiers: &[]settingsproto.OtelStringExpression{
							{Expression: `resource.attributes["missing"]`},
						},

						Tags: &[]settingsproto.OtelTagMapping{
							settingsproto.NewValueTagMapping(anyExpr(`span.attributes["non-existing-attr4"]`), "priority"),
						},
					},
					Required: &settingsproto.OtelComponentMappingFieldMapping{
						Tags: &[]settingsproto.OtelTagMapping{
							settingsproto.NewValueTagMapping(anyExpr("span.attributes.kind"), "kind"),
							settingsproto.NewValueTagMapping(anyExpr("span.attributes.amount"), "amount"),
						},
					},
				},
			},
			evalContext: spanEvalContext,
			vars: map[string]any{
				"namespace": "payments_ns",
			},
			want: &topostreamv1.TopologyStreamComponent{
				ExternalId:  "billing",
				Identifiers: []string{"billing"},
				Name:        "billing",
				TypeName:    "service",
				Tags:        []string{"kind:licence", "amount:1000"},
			},
			expectErr: nil,
		},
		{
			name: "optional fields with invalid expression still produce an error",
			mapping: &settingsproto.OtelComponentMapping{
				Output: settingsproto.OtelComponentMappingOutput{
					Identifier: strExpr(`resource.attributes["service.name"]`),
					Name:       strExpr(`resource.attributes.name']`),
					TypeName:   strExpr(`'service'`),
					Optional: &settingsproto.OtelComponentMappingFieldMapping{
						AdditionalIdentifiers: &[]settingsproto.OtelStringExpression{
							{Expression: `uhoh`},
						},

						Tags: &[]settingsproto.OtelTagMapping{
							settingsproto.NewValueTagMapping(anyExpr(`span.attributes["nope`), "priority"),
						},
					},
					Required: &settingsproto.OtelComponentMappingFieldMapping{
						Tags: &[]settingsproto.OtelTagMapping{
							settingsproto.NewValueTagMapping(anyExpr("span.attributes['kind']"), "kind"),
							settingsproto.NewValueTagMapping(anyExpr("span.attributes['amount']"), "amount"),
						},
					},
				},
			},
			evalContext: spanEvalContext,
			vars: map[string]any{
				"namespace": "payments_ns",
			},
			want: nil,
			expectErr: []error{
				errors.New("optional.additionalIdentifiers: ERROR: <input>:1:1: undeclared reference to 'uhoh' (in container '')\n | uhoh\n | ^"),
				errors.New("name: ERROR: <input>:1:25: Syntax error: token recognition error at: '']'\n | resource.attributes.name']\n | ........................^"),
			},
		},
	}

	mapper := NewMapper(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
			got, err := mapper.MapComponent(tt.mapping, eval, tt.evalContext.CloneWithVariables(tt.vars))
			assert.Equal(t, errorStrings(tt.expectErr), errorStrings(err))
			if tt.want != nil {
				sort.Strings(tt.want.Tags)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestResolveTagMappings(t *testing.T) {
	testSpan := ptrace.NewSpan()

	testScope := ptrace.NewScopeSpans()
	testScope.Scope().Attributes().PutStr("telemetry.sdk.lang", "java")
	testScope.Scope().Attributes().PutStr("telemetry.sdk.version", "1.0")
	testScope.Scope().Attributes().PutInt("telemetry.sdk.intAttr", 5)

	testResource := ptrace.NewResourceSpans()
	testResource.Resource().Attributes().PutStr("name", "microservice")
	testResource.Resource().Attributes().PutStr("service.name", "billing")

	// slice attribute type
	args := testResource.Resource().Attributes().PutEmptySlice("process.command_args")
	args.AppendEmpty().SetStr("java")
	args.AppendEmpty().SetStr("-jar")
	args.AppendEmpty().SetStr("app.jar")

	// map attribute type
	depMap := testResource.Resource().Attributes().PutEmptyMap("deployment")
	depMap.PutStr("region", "eu-west-1")
	depMap.PutStr("env", "prod")

	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	ctx := NewSpanEvalContext(
		NewSpan("name", "client", "ok", "", testSpan.Attributes().AsRaw()),
		NewScope("name", "version", testScope.Scope().Attributes().AsRaw()),
		NewResource(testResource.Resource().Attributes().AsRaw()),
	)

	tests := []struct {
		name          string
		mappings      []settingsproto.OtelTagMapping
		want          map[string]string
		errorContains string
	}{
		{
			name: "simple mapping without pattern",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewValueTagMapping(anyExpr(`resource.attributes["service.name"]`), "service.name"),
				settingsproto.NewValueTagMapping(anyExpr("'static-value'"), "static"),
			},
			want: map[string]string{
				"service.name": "billing",
				"static":       "static-value",
			},
		},
		{
			name: "mapping with regex pattern and capture group",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewEntriesTagMapping(anyExpr("scope.attributes"), ptr("telemetry.sdk.(.*)"), ptr("otel.${1}")),
			},
			want: map[string]string{
				"otel.lang":    "java",
				"otel.version": "1.0",
				"otel.intAttr": "5", // make sure we can stringify other types
			},
		},
		{
			name: "mapping with multiple capture groups",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewEntriesTagMapping(anyExpr("scope.attributes"), ptr("telemetry.(sdk).(.*)"), ptr("otel.${1}.${2}")),
			},
			want: map[string]string{
				"otel.sdk.lang":    "java",
				"otel.sdk.version": "1.0",
				"otel.sdk.intAttr": "5",
			},
		},
		{
			name: "mapping with regex that matches nothing",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewEntriesTagMapping(anyExpr("scope.attributes"), ptr("foo(.*)"), ptr("ignored.${1}")),
			},
			want: map[string]string{}, // no matches
		},
		{
			name: "mixed simple and regex mappings",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewValueTagMapping(anyExpr(`resource.attributes["service.name"]`), "service"),
				settingsproto.NewEntriesTagMapping(anyExpr("scope.attributes"), ptr("telemetry.sdk.(.*)"), ptr("otel.${1}")),
			},
			want: map[string]string{
				"service":      "billing",
				"otel.lang":    "java",
				"otel.version": "1.0",
				"otel.intAttr": "5",
			},
		},
		{
			name: "values without pattern are converted the same way as pattern matches",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewValueTagMapping(anyExpr(`scope.attributes["telemetry.sdk.intAttr"]`), "int"),
				settingsproto.NewValueTagMapping(anyExpr(`resource.attributes["service.name"] == "billing"`), "bool"),
				settingsproto.NewValueTagMapping(anyExpr(`resource.attributes["process.command_args"]`), "list"),
				settingsproto.NewValueTagMapping(anyExpr(`resource.attributes["deployment"]`), "map"),
			},
			want: map[string]string{
				"int":  "5",
				"bool": "true",
				"list": "java -jar app.jar",
				"map":  `{"env":"prod","region":"eu-west-1"}`,
			},
		},
		// cases for group merge mapping and explicit mapping trying to populate the same key
		{
			name: "explicit mapping overrides merged group key",
			mappings: []settingsproto.OtelTagMapping{
				// Group mapping injects all scope Attributes with pattern
				settingsproto.NewEntriesTagMapping(anyExpr("scope.attributes"), ptr("telemetry.sdk.(.*)"), ptr("otel.${1}")),
				// Explicit mapping for one key that would otherwise be produced by the group
				settingsproto.NewValueTagMapping(anyExpr("'overridden-value'"), "otel.lang"),
			},
			want: map[string]string{
				"otel.lang":    "overridden-value", // explicit wins
				"otel.version": "1.0",
				"otel.intAttr": "5",
			},
		},
		{
			name: "merged group mapping does not override explicit key",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewValueTagMapping(anyExpr("'explicit-value'"), "otel.lang"),
				settingsproto.NewEntriesTagMapping(anyExpr("scope.attributes"), ptr("telemetry.sdk.(.*)"), ptr("otel.${1}")),
			},
			want: map[string]string{
				"otel.lang":    "explicit-value", // explicit preserved
				"otel.version": "1.0",
				"otel.intAttr": "5",
			},
		},
		{
			name: "explicit mapping overrides merged resource attribute",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewEntriesTagMapping(anyExpr("resource.attributes"), ptr("(.*)"), ptr("res.${1}")),
				settingsproto.NewValueTagMapping(anyExpr("'special'"), "res.name"),
			},
			want: map[string]string{
				"res.service.name":         "billing",
				"res.name":                 "special", // explicit wins over merged
				"res.deployment":           `{"env":"prod","region":"eu-west-1"}`,
				"res.process.command_args": "java -jar app.jar",
			},
		},
		{
			name: "merge full attribute map without overrides",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewEntriesTagMapping(anyExpr("scope.attributes"), ptr("(.*)"), ptr("all.${1}")),
			},
			want: map[string]string{
				"all.telemetry.sdk.lang":    "java",
				"all.telemetry.sdk.version": "1.0",
				"all.telemetry.sdk.intAttr": "5",
			},
		},
		{
			name: "merge filtered attribute map by prefix",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewEntriesTagMapping(anyExpr("scope.attributes"), ptr("telemetry.sdk.(.*)"), ptr("filtered.${1}")),
			},
			want: map[string]string{
				"filtered.lang":    "java",
				"filtered.version": "1.0",
				"filtered.intAttr": "5",
			},
		},
		{
			name: "invalid source: not a map with pattern",
			mappings: []settingsproto.OtelTagMapping{
				settingsproto.NewEntriesTagMapping(anyExpr("resource.attributes['service.name']"), ptr("telemetry.sdk.(.*)"), ptr("oops")),
			},
			want:          map[string]string{},
			errorContains: "expected 'map[string]any', got 'string'",
		},
	}

	mapper := NewMapper(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, errs := mapper.ResolveTagMappings(tt.mappings, eval, ctx)
			if tt.errorContains != "" {
				require.NotEmpty(t, errs, "expected an error but got none")
				require.Contains(t, errs[0].Error(), tt.errorContains)
			} else {
				require.Empty(t, errs, "expected no errors but got %v", errs)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestResolveTagMappings_ComputedCollections(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	baseCtx := NewSpanEvalContext(
		NewSpan("name", "client", "ok", "", map[string]any{}),
		NewScope("name", "version", map[string]any{}),
		NewResource(map[string]any{"service.name": "billing", "replicas": int64(3)}),
	)
	vars, varErrs := EvalVariables(eval, baseCtx, &[]settingsproto.OtelVariableMapping{
		{Name: "list", Value: anyExpr(`["a", resource.attributes["service.name"]]`)},
		{Name: "map", Value: anyExpr(`{"service": resource.attributes["service.name"], "nested": {"n": 1}}`)},
		{Name: "bag", Value: anyExpr(`{"computed.list": [1, 2], "computed.map": {"k": true}}`)},
	})
	require.Empty(t, varErrs)
	ctx := baseCtx.CloneWithVariables(vars)

	mapper := NewMapper(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	got, errs := mapper.ResolveTagMappings([]settingsproto.OtelTagMapping{
		settingsproto.NewValueTagMapping(anyExpr(`["x", resource.attributes["replicas"]]`), "list"),
		settingsproto.NewValueTagMapping(anyExpr(`{"replicas": resource.attributes["replicas"]}`), "map"),
		settingsproto.NewValueTagMapping(anyExpr(`vars.list`), "var.list"),
		settingsproto.NewValueTagMapping(anyExpr(`vars.map`), "var.map"),
		settingsproto.NewEntriesTagMapping(anyExpr(`vars.bag`), ptr(`computed\.(.*)`), ptr("bag.${1}")),
	}, eval, ctx)

	require.Empty(t, errs)
	assert.Equal(t, map[string]string{
		"list":     "x 3",
		"map":      `{"replicas":3}`,
		"var.list": "a billing",
		"var.map":  `{"nested":{"n":1},"service":"billing"}`,
		"bag.list": "1 2",
		"bag.map":  `{"k":true}`,
	}, got)
}

func TestResolveKeyValueMappings_Variants(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	ctx := NewSpanEvalContext(
		NewSpan("name", "client", "ok", "", map[string]any{}),
		NewScope("name", "version", map[string]any{}),
		NewResource(map[string]any{"app": "cart", "label.tier": "web", "replicas": int64(3)}),
	)
	mapper := NewMapper(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	attrs := anyExpr("resource.attributes")

	t.Run("entries without keyPattern and targetTemplate keep every key", func(t *testing.T) {
		got, errs := mapper.ResolvePropertyMappings([]settingsproto.OtelPropertyMapping{
			settingsproto.NewEntriesPropertyMapping(attrs, nil, nil),
		}, eval, ctx)
		require.Empty(t, errs)
		assert.Equal(t, map[string]string{"app": "cart", "label.tier": "web", "replicas": "3"}, got)
	})

	t.Run("targetTemplate without keyPattern refers to the whole key", func(t *testing.T) {
		got, errs := mapper.ResolveTagMappings([]settingsproto.OtelTagMapping{
			settingsproto.NewEntriesTagMapping(attrs, nil, ptr("attr.${0}")),
		}, eval, ctx)
		require.Empty(t, errs)
		assert.Equal(t, map[string]string{"attr.app": "cart", "attr.label.tier": "web", "attr.replicas": "3"}, got)
	})

	t.Run("keyPattern without targetTemplate keeps the matching keys", func(t *testing.T) {
		got, errs := mapper.ResolveTagMappings([]settingsproto.OtelTagMapping{
			settingsproto.NewEntriesTagMapping(attrs, ptr(`^label\.`), nil),
		}, eval, ctx)
		require.Empty(t, errs)
		assert.Equal(t, map[string]string{"label.tier": "web"}, got)
	})

	t.Run("tags and properties resolve the same mappings the same way", func(t *testing.T) {
		tags, tagErrs := mapper.ResolveTagMappings([]settingsproto.OtelTagMapping{
			settingsproto.NewValueTagMapping(anyExpr(`resource.attributes["replicas"]`), "replicas"),
			settingsproto.NewEntriesTagMapping(attrs, ptr(`^label\.(.*)$`), ptr("${1}")),
		}, eval, ctx)
		properties, propertyErrs := mapper.ResolvePropertyMappings([]settingsproto.OtelPropertyMapping{
			settingsproto.NewValuePropertyMapping(anyExpr(`resource.attributes["replicas"]`), "replicas"),
			settingsproto.NewEntriesPropertyMapping(attrs, ptr(`^label\.(.*)$`), ptr("${1}")),
		}, eval, ctx)
		require.Empty(t, tagErrs)
		require.Empty(t, propertyErrs)
		assert.Equal(t, map[string]string{"replicas": "3", "tier": "web"}, tags)
		assert.Equal(t, tags, properties)
	})

	t.Run("tag mappings without kind are read in the compatibility form", func(t *testing.T) {
		var mappings []settingsproto.OtelTagMapping
		require.NoError(t, json.Unmarshal([]byte(`[
			{"source": {"expression": "resource.attributes[\"app\"]"}, "target": "app"},
			{"source": {"expression": "resource.attributes"}, "target": "l.${1}", "pattern": "^label\\.(.*)$"}
		]`), &mappings))
		got, errs := mapper.ResolveTagMappings(mappings, eval, ctx)
		require.Empty(t, errs)
		assert.Equal(t, map[string]string{"app": "cart", "l.tier": "web"}, got)
	})

	t.Run("nested keys that collide after conversion to strings fail", func(t *testing.T) {
		got, errs := mapper.ResolvePropertyMappings([]settingsproto.OtelPropertyMapping{
			settingsproto.NewEntriesPropertyMapping(anyExpr(`{'outer': {1: 'number', '1': 'text'}}`), nil, nil),
		}, eval, ctx)
		assert.Empty(t, got)
		require.Len(t, errs, 1)
		assert.ErrorContains(t, errs[0], "duplicate map key '1' after converting keys to strings")
	})

	t.Run("unknown kind is reported", func(t *testing.T) {
		var mappings []settingsproto.OtelPropertyMapping
		require.NoError(t, json.Unmarshal([]byte(`[{"kind": "other", "source": {"expression": "resource.attributes"}}]`), &mappings))
		got, errs := mapper.ResolvePropertyMappings(mappings, eval, ctx)
		assert.Empty(t, got)
		require.Len(t, errs, 1)
		assert.EqualError(t, errs[0], `invalid OtelPropertyMapping: unknown mapping kind "other"`)
	})
}

func TestMapping_MapRelation(t *testing.T) {
	spanEvalContext := &ExpressionEvalContext{
		Span: NewSpan("name", "client", "ok", "", map[string]any{
			"kind":     "licence",
			"amount":   1000,
			"priority": "urgent",
			"env.name": "prod",
		}),
		Scope: NewScope("kamon", "version", map[string]any{
			"name": "kamon",
		}),
		Resource: NewResource(map[string]any{
			"name":              "microservice",
			"service.name":      "billing",
			"service.namespace": "billing-ns",
		}),
	}

	// Same as spanEvalContext but with a span attribute carrying the dependency type, used to
	// exercise resolving dependencyType from an expression.
	relationEvalContext := &ExpressionEvalContext{
		Span: NewSpan("name", "client", "ok", "", map[string]any{
			"dependency.type": "CONNECTION",
		}),
		Scope: spanEvalContext.Scope,
		Resource: NewResource(map[string]any{
			"service.name": "billing",
		}),
	}

	//nolint:govet
	tests := []struct {
		name        string
		mapping     *settingsproto.OtelRelationMapping
		evalContext *ExpressionEvalContext
		vars        map[string]any
		want        *topostreamv1.TopologyStreamRelation
		expectErr   []error
	}{
		{
			name: "valid relation mapping with hierarchical dependency type",
			mapping: &settingsproto.OtelRelationMapping{
				Output: settingsproto.OtelRelationMappingOutput{
					SourceId:       strExpr(`resource.attributes["service.name"]`),
					TargetId:       strExpr(`'database'`),
					TypeName:       strExpr("'query'"),
					DependencyType: strExpr("'HIERARCHICAL'"),
				},
			},
			evalContext: spanEvalContext,
			vars:        map[string]any{},
			want: &topostreamv1.TopologyStreamRelation{
				ExternalId:       "billing-database",
				SourceIdentifier: "billing",
				TargetIdentifier: "database",
				Name:             "",
				TypeName:         "query",
				DependencyType:   topostreamv1.TopologyStreamRelationDependencyType_TOPOLOGY_STREAM_RELATION_DEPENDENCY_TYPE_HIERARCHICAL,
				Tags:             nil,
			},
			expectErr: nil,
		},
		{
			name: "dependency type resolved from an expression",
			mapping: &settingsproto.OtelRelationMapping{
				Output: settingsproto.OtelRelationMappingOutput{
					SourceId:       strExpr(`resource.attributes["service.name"]`),
					TargetId:       strExpr(`'database'`),
					TypeName:       strExpr("'query'"),
					DependencyType: strExpr(`span.attributes["dependency.type"]`),
				},
			},
			evalContext: relationEvalContext,
			vars:        map[string]any{},
			want: &topostreamv1.TopologyStreamRelation{
				ExternalId:       "billing-database",
				SourceIdentifier: "billing",
				TargetIdentifier: "database",
				Name:             "",
				TypeName:         "query",
				DependencyType:   topostreamv1.TopologyStreamRelationDependencyType_TOPOLOGY_STREAM_RELATION_DEPENDENCY_TYPE_CONNECTION,
				Tags:             nil,
			},
			expectErr: nil,
		},
		{
			name: "unknown dependency type falls back to unspecified",
			mapping: &settingsproto.OtelRelationMapping{
				Output: settingsproto.OtelRelationMappingOutput{
					SourceId:       strExpr(`resource.attributes["service.name"]`),
					TargetId:       strExpr(`'database'`),
					TypeName:       strExpr("'query'"),
					DependencyType: strExpr("'UNCLASSIFIED'"),
				},
			},
			evalContext: spanEvalContext,
			vars:        map[string]any{},
			want: &topostreamv1.TopologyStreamRelation{
				ExternalId:       "billing-database",
				SourceIdentifier: "billing",
				TargetIdentifier: "database",
				Name:             "",
				TypeName:         "query",
				DependencyType:   topostreamv1.TopologyStreamRelationDependencyType_TOPOLOGY_STREAM_RELATION_DEPENDENCY_TYPE_UNSPECIFIED,
				Tags:             nil,
			},
			expectErr: nil,
		},
		{
			name: "invalid expression for dependency type fails",
			mapping: &settingsproto.OtelRelationMapping{
				Output: settingsproto.OtelRelationMappingOutput{
					SourceId:       strExpr(`resource.attributes["service.name"]`),
					TargetId:       strExpr(`'database'`),
					TypeName:       strExpr("'query'"),
					DependencyType: strExpr("not here"),
				},
			},
			evalContext: spanEvalContext,
			vars:        map[string]any{},
			want:        nil,
			expectErr:   []error{errors.New("dependencyType: ERROR: <input>:1:5: Syntax error: extraneous input 'here' expecting <EOF>\n | not here\n | ....^")},
		},
		{
			name: "missing mandatory attributes",
			mapping: &settingsproto.OtelRelationMapping{
				Output: settingsproto.OtelRelationMappingOutput{
					SourceId:       strExpr(`span.attributes["non-existing"]`),
					TargetId:       strExpr("'database'"),
					TypeName:       strExpr(`'query'`),
					DependencyType: strExpr(`'HIERARCHICAL'`),
				},
			},
			evalContext: spanEvalContext,
			vars:        map[string]any{},
			want:        nil,
			expectErr:   []error{errors.New("sourceId: no such key: non-existing")},
		},
	}

	mapper := NewMapper(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
			got, err := mapper.MapRelation(tt.mapping, eval, tt.evalContext.CloneWithVariables(tt.vars))
			assert.Equal(t, errorStrings(tt.expectErr), errorStrings(err))
			if got != nil {
				sort.Strings(got.Tags)
			}
			if tt.want != nil {
				sort.Strings(tt.want.Tags)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func errorStrings(errs []error) []string {
	out := make([]string, len(errs))
	for i, e := range errs {
		out[i] = e.Error()
	}
	return out
}

func TestNestedConfigurationAndStatus(t *testing.T) {
	evaluator, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, time.Minute))
	require.NoError(t, err)
	mapper := NewMapper(context.Background(), makeMeteredCacheSettings(100, time.Minute))
	ctx := NewLogEvalContext(NewLog("object", map[string]any{
		"metadata": map[string]any{"name": "example", "managedFields": []any{"noise"}},
		"spec":     map[string]any{"replicas": int64(2)},
	}, nil), nil, NewResource(nil))
	mapping := &settingsproto.OtelComponentMapping{
		Output: settingsproto.OtelComponentMappingOutput{
			Identifier: strExpr("'example'"), Name: strExpr("'example'"), TypeName: strExpr("'service'"),
			Required: &settingsproto.OtelComponentMappingFieldMapping{
				Configuration: ptr(anyExpr("{'metadata': omit(log.body.metadata, ['managedFields']), 'spec': log.body.spec}")),
			},
			Optional: &settingsproto.OtelComponentMappingFieldMapping{
				Status: ptr(anyExpr("{'conditions': [{'ready': true, 'reason': null}], 'nested': {'count': 2}}")),
			},
		},
	}
	component, errs := mapper.MapComponent(mapping, evaluator, ctx)
	require.Empty(t, errs)
	require.NotNil(t, component)
	require.NotNil(t, component.ResourceDefinition)
	require.Equal(t, map[string]any{
		"metadata": map[string]any{"name": "example"},
		"spec":     map[string]any{"replicas": float64(2)},
	}, component.ResourceDefinition.AsMap())
	require.NotNil(t, component.StatusData)
	require.Equal(t, map[string]any{
		"conditions": []any{map[string]any{"ready": true, "reason": nil}},
		"nested":     map[string]any{"count": float64(2)},
	}, component.StatusData.AsMap())
}

func TestResolveTagMappings_RegexTargets(t *testing.T) {
	testResource := ptrace.NewResourceSpans()
	attrs := testResource.Resource().Attributes()
	attrs.PutStr("old.threshold", "1")
	attrs.PutStr("new.threshold", "2")
	attrs.PutStr("label.app", "cart")
	attrs.PutEmptyBytes("blob").FromRaw([]byte{1, 2})

	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	ctx := NewSpanEvalContext(
		NewSpan("name", "client", "ok", "", ptrace.NewSpan().Attributes().AsRaw()),
		NewScope("name", "version", ptrace.NewScopeSpans().Scope().Attributes().AsRaw()),
		NewResource(attrs.AsRaw()),
	)
	mapper := NewMapper(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))

	t.Run("source keys mapping to the same target resolve in sorted key order", func(t *testing.T) {
		mappings := []settingsproto.OtelTagMapping{settingsproto.NewEntriesTagMapping(anyExpr("resource.attributes"), ptr(`(?:old|new)\.(threshold)`), ptr("${1}"))}
		for i := 0; i < 20; i++ {
			got, errs := mapper.ResolveTagMappings(mappings, eval, ctx)
			require.Empty(t, errs)
			assert.Equal(t, map[string]string{"threshold": "2"}, got)
		}
	})

	t.Run("braced capture group followed by text, unmatched bytes value ignored", func(t *testing.T) {
		got, errs := mapper.ResolveTagMappings([]settingsproto.OtelTagMapping{settingsproto.NewEntriesTagMapping(anyExpr("resource.attributes"), ptr(`label\.(.*)`), ptr("selector_${1}_label"))}, eval, ctx)
		require.Empty(t, errs)
		assert.Equal(t, map[string]string{"selector_app_label": "cart"}, got)
	})
}

func TestResolveTagMappings_DurationsAndTimestamps(t *testing.T) {
	eval, _ := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))
	ctx := NewSpanEvalContext(
		NewSpan("name", "client", "ok", "", ptrace.NewSpan().Attributes().AsRaw()),
		NewScope("name", "version", ptrace.NewScopeSpans().Scope().Attributes().AsRaw()),
		NewResource(ptrace.NewResourceSpans().Resource().Attributes().AsRaw()),
	)
	mapper := NewMapper(context.Background(), makeMeteredCacheSettings(100, 30*time.Second))

	got, errs := mapper.ResolveTagMappings([]settingsproto.OtelTagMapping{
		settingsproto.NewValueTagMapping(anyExpr("timestamp('2024-01-02T03:04:05.5+02:00')"), "at"),
		settingsproto.NewValueTagMapping(anyExpr("[duration('90s'), duration('1.5s')]"), "d"),
		settingsproto.NewEntriesTagMapping(anyExpr("{'m': {'d': duration('1ns')}}"), nil, nil),
	}, eval, ctx)
	assert.Empty(t, errs)
	assert.Equal(t, map[string]string{"at": "2024-01-02T01:04:05.5Z", "d": "90s 1.5s", "m": `{"d":"0.000000001s"}`}, got)
}
