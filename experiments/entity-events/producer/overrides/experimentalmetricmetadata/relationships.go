// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package experimentalmetricmetadata

// EntityRelationship describes a directed relationship to another entity.
type EntityRelationship struct {
	Type       string
	EntityType string
	ID         map[string]string
}

// SetRelationships replaces the complete relationship set in specification events.
// Legacy events do not have a relationship encoding.
func (s EntityStateDetails) SetRelationships(relationships []EntityRelationship) {
	const attribute = "entity.relationships"
	s.orig.Attributes().Remove(attribute)
	if !useEntityEventsSpecification() || len(relationships) == 0 {
		return
	}
	out := s.orig.Attributes().PutEmptySlice(attribute)
	for _, relationship := range relationships {
		item := out.AppendEmpty().SetEmptyMap()
		item.PutStr("relationship.type", relationship.Type)
		item.PutStr("entity.type", relationship.EntityType)
		id := item.PutEmptyMap("entity.id")
		for key, value := range relationship.ID {
			id.PutStr(key, value)
		}
	}
}
