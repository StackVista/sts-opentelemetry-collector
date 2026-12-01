// Package entityidentity resolves the experiment's fixed-schema OTel entity identities.
package entityidentity

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// Identifier encodes the entity type and complete string-valued identifying map.
func Identifier(entityType string, attributes map[string]any) (string, error) {
	if entityType == "" {
		return "", fmt.Errorf("entity type must not be empty")
	}
	if len(attributes) == 0 {
		return "", fmt.Errorf("entity ID must not be empty")
	}
	for key, value := range attributes {
		if key == "" {
			return "", fmt.Errorf("entity ID keys must not be empty")
		}
		if _, ok := value.(string); !ok {
			return "", fmt.Errorf("entity ID attribute %q must be a string, got %T", key, value)
		}
	}
	// encoding/json sorts string map keys and escapes both keys and values.
	canonical, err := json.Marshal([]any{entityType, attributes})
	if err != nil {
		return "", fmt.Errorf("encode entity identity: %w", err)
	}
	digest := sha256.Sum256(canonical)
	return "urn:otel:entity:v1:" + hex.EncodeToString(digest[:]), nil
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
