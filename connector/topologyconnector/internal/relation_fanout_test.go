//nolint:testpackage
package internal

import (
	"context"
	"testing"
	"time"

	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/entityidentity"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"github.com/stretchr/testify/require"
)

func TestRelationFanOut(t *testing.T) {
	evaluator, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, time.Minute))
	require.NoError(t, err)
	sourceID, err := entityidentity.Identifier("example.service", map[string]any{"id": "checkout"})
	require.NoError(t, err)
	mapping := &settingsproto.OtelRelationMapping{
		IterateOver: ptr(anyExpr("resource.attributes['relationships']")),
		Vars: &[]settingsproto.OtelVariableMapping{
			{Name: "source", Value: anyExpr("entityIdentifier('example.service', {'id': 'checkout'})")},
		},
		Output: settingsproto.OtelRelationMappingOutput{
			SourceId:       strExpr("vars.source"),
			TargetId:       strExpr("entityIdentifier(item['entity.type'], item['entity.id'])"),
			TypeName:       strExpr("item['relationship.type']"),
			DependencyType: strExpr("'CONNECTION'"),
		},
	}
	payments := map[string]any{
		"entity.type": "example.service", "entity.id": map[string]any{"id": "payments"}, "relationship.type": "calls",
	}
	storage := map[string]any{
		"entity.type": "example.database", "entity.id": map[string]any{"id": "inventory"}, "relationship.type": "queries",
	}
	otherType := map[string]any{
		"entity.type": "example.service", "entity.id": map[string]any{"id": "payments"}, "relationship.type": "depends_on",
	}
	for _, tc := range []struct {
		name          string
		list          any
		expectedCount int
		expectError   string
	}{
		{"two relationships", []any{payments, storage}, 2, ""},
		{"empty", []any{}, 0, ""},
		{"duplicate", []any{payments, payments}, 1, ""},
		{"same endpoints different types", []any{payments, otherType}, 2, ""},
		{"wrong list type", "bad", 0, "must evaluate to a list"},
		{"null", nil, 0, "must evaluate to a list"},
		{"invalid item rejects whole set", []any{payments, map[string]any{}}, 0, "item 1"},
		{"too many", make([]any, maxRelationFanOut+1), 0, "exceeds the limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &ExpressionEvalContext{
				Resource: NewResource(map[string]any{"relationships": tc.list}),
			}
			relations, errs := convertToRelations(evaluator, &Mapper{}, ctx, mapping)
			if tc.expectError != "" {
				require.NotEmpty(t, errs)
				require.Contains(t, errs[0].Error(), tc.expectError)
				require.Empty(t, relations)
				return
			}
			require.Empty(t, errs)
			require.Len(t, relations, tc.expectedCount)
			for _, relation := range relations {
				require.Equal(t, sourceID, relation.SourceIdentifier)
			}
		})
	}
}

func TestEntityIdentifierCELRejectsNonStringValues(t *testing.T) {
	evaluator, err := NewCELEvaluator(context.Background(), makeMeteredCacheSettings(100, time.Minute))
	require.NoError(t, err)
	_, err = evaluator.EvalStringExpression(strExpr("entityIdentifier('example', {'id': 42})"),
		&ExpressionEvalContext{Resource: NewResource(nil)})
	require.ErrorContains(t, err, "must be a string")
}
