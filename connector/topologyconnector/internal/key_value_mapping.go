package internal

import (
	"encoding/json"
	"fmt"

	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
)

// KeyValueMapping is the decoded form of a tag or property mapping.
// Tags and properties share it, so both are evaluated the same way.
type KeyValueMapping struct {
	Source settingsproto.OtelAnyExpression
	// Entries selects the entries variant, which maps each entry of the source map;
	// otherwise Target receives the source value.
	Entries        bool
	Target         string
	KeyPattern     *string
	TargetTemplate *string
}

type keyValueMappingUnion interface {
	Discriminator() (string, error)
	AsOtelValueMapping() (settingsproto.OtelValueMapping, error)
	AsOtelEntriesMapping() (settingsproto.OtelEntriesMapping, error)
	MarshalJSON() ([]byte, error)
}

// compatibilityTagMapping is the tag mapping form without `kind`,
// as sent by servers that predate the value and entries variants.
type compatibilityTagMapping struct {
	Source  settingsproto.OtelAnyExpression `json:"source"`
	Target  string                          `json:"target"`
	Pattern *string                         `json:"pattern,omitempty"`
}

func DecodeTagMapping(m settingsproto.OtelTagMapping) (KeyValueMapping, error) {
	return decodeKeyValueMapping(m)
}

func DecodePropertyMapping(m settingsproto.OtelPropertyMapping) (KeyValueMapping, error) {
	return decodeKeyValueMapping(m)
}

func decodeKeyValueMapping(m keyValueMappingUnion) (KeyValueMapping, error) {
	kind, err := m.Discriminator()
	if err != nil {
		return KeyValueMapping{}, err
	}
	switch kind {
	case string(settingsproto.Value):
		v, err := m.AsOtelValueMapping()
		if err != nil {
			return KeyValueMapping{}, err
		}
		return KeyValueMapping{Source: v.Source, Target: v.Target}, nil
	case string(settingsproto.Entries):
		e, err := m.AsOtelEntriesMapping()
		if err != nil {
			return KeyValueMapping{}, err
		}
		return KeyValueMapping{
			Source: e.Source, Entries: true, KeyPattern: e.KeyPattern, TargetTemplate: e.TargetTemplate,
		}, nil
	case "":
		raw, err := m.MarshalJSON()
		if err != nil {
			return KeyValueMapping{}, err
		}
		var c compatibilityTagMapping
		if err := json.Unmarshal(raw, &c); err != nil {
			return KeyValueMapping{}, err
		}
		if c.Pattern == nil {
			return KeyValueMapping{Source: c.Source, Target: c.Target}, nil
		}
		target := c.Target
		return KeyValueMapping{Source: c.Source, Entries: true, KeyPattern: c.Pattern, TargetTemplate: &target}, nil
	default:
		return KeyValueMapping{}, fmt.Errorf("unknown mapping kind %q", kind)
	}
}
