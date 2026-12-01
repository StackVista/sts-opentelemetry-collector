package entityidentity_test

import (
	"testing"

	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/entityidentity"
	"github.com/stretchr/testify/require"
)

func TestEventReferenceAndRelationshipAgree(t *testing.T) {
	id := map[string]any{"service.name": "checkout", "service.namespace": "shop"}
	event, err := entityidentity.Identifier("service", id)
	require.NoError(t, err)
	target, err := entityidentity.Identifier("service", map[string]any{
		"service.namespace": "shop", "service.name": "checkout",
	})
	require.NoError(t, err)
	reference, err := entityidentity.ResolveReference("service",
		[]string{"service.namespace", "service.name"},
		map[string]any{"service.name": "checkout", "service.namespace": "shop", "service.version": "2.0"},
	)
	require.NoError(t, err)
	require.Equal(t, event, target)
	require.Equal(t, event, reference)

	otherType, err := entityidentity.Identifier("other.service", id)
	require.NoError(t, err)
	require.NotEqual(t, event, otherType)
	subset, err := entityidentity.Identifier("service", map[string]any{"service.name": "checkout"})
	require.NoError(t, err)
	require.NotEqual(t, event, subset)
}

func TestAmbiguousSeparatorsRemainDistinct(t *testing.T) {
	first, err := entityidentity.Identifier("example", map[string]any{"a": "b,c=d"})
	require.NoError(t, err)
	second, err := entityidentity.Identifier("example", map[string]any{"a": "b", "c": "d"})
	require.NoError(t, err)
	require.NotEqual(t, first, second)
}

func TestInvalidIdentity(t *testing.T) {
	for _, tc := range []struct {
		name       string
		entityType string
		id         map[string]any
	}{
		{"empty type", "", map[string]any{"id": "1"}},
		{"empty map", "example", nil},
		{"empty key", "example", map[string]any{"": "1"}},
		{"integer", "example", map[string]any{"id": 1}},
		{"null", "example", map[string]any{"id": nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := entityidentity.Identifier(tc.entityType, tc.id)
			require.Error(t, err)
		})
	}
	_, err := entityidentity.ResolveReference("example", []string{"missing"}, map[string]any{"name": "demo"})
	require.ErrorContains(t, err, "missing")
}
