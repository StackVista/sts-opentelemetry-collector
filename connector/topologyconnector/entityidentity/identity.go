// Package entityidentity resolves the experiment's fixed-schema OTel entity identities.
package entityidentity

import (
	"fmt"
	"net/url"
	"sort"
	"strings"
)

// Identifier encodes the entity type and complete string-valued identifying map.
func Identifier(entityType string, attributes map[string]any) (string, error) {
	if entityType == "" {
		return "", fmt.Errorf("entity type must not be empty")
	}
	if len(attributes) == 0 {
		return "", fmt.Errorf("entity ID must not be empty")
	}
	keys := make([]string, 0, len(attributes))
	for key := range attributes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, key := range keys {
		if key == "" {
			return "", fmt.Errorf("entity ID keys must not be empty")
		}
		value, ok := attributes[key].(string)
		if !ok {
			return "", fmt.Errorf("entity ID attribute %q must be a string, got %T", key, attributes[key])
		}
		parts[i] = escapeSegment(key) + "=" + escapeSegment(value)
	}
	return "urn:otel:entity:v1:" + escapeSegment(entityType) + ":" + strings.Join(parts, ","), nil
}

func escapeSegment(value string) string {
	return strings.ReplaceAll(url.QueryEscape(value), "+", "%20")
}

// ResolveReference selects only idKeys from the enclosing Resource attributes.
// Schema compatibility is a caller precondition for this fixed-schema experiment.
func ResolveReference(entityType string, idKeys []string, resource map[string]any) (string, error) {
	attributes := make(map[string]any, len(idKeys))
	for _, key := range idKeys {
		value, exists := resource[key]
		if !exists {
			return "", fmt.Errorf("EntityRef identifying attribute %q is missing", key)
		}
		attributes[key] = value
	}
	return Identifier(entityType, attributes)
}
