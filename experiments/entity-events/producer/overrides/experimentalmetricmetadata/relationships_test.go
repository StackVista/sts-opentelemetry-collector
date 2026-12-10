// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package experimentalmetricmetadata

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRelationshipEncoding(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "specification"}[enabled], func(t *testing.T) {
			setEntityEventsSpecificationGate(t, enabled)
			events := NewEntityEventsSlice()
			state := events.AppendEmpty().SetEntityState()
			state.SetRelationships([]EntityRelationship{{
				Type: "part_of", EntityType: "example.owner",
				ID: map[string]string{"cluster": "example", "uid": "owner-1"},
			}})
			logs := events.ConvertAndMoveToLogs()
			record := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
			value, found := record.Attributes().Get("entity.relationships")
			require.Equal(t, enabled, found)
			if enabled {
				require.Equal(t, []any{map[string]any{
					"relationship.type": "part_of",
					"entity.type":       "example.owner",
					"entity.id":         map[string]any{"cluster": "example", "uid": "owner-1"},
				}}, value.AsRaw())
			}
			state.SetRelationships(nil)
			_, found = record.Attributes().Get("entity.relationships")
			require.False(t, found, "an omitted array represents an empty relationship set")
		})
	}
}
