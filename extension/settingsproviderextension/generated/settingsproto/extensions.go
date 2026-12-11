package settingsproto

import (
	"bytes"
	"fmt"
	"reflect"
)

// NOTE: these extensions/helpers are not auto-generated

// SizeOfRawSetting returns the size of the underlying raw encoded JSON value.
// The helper exists because the union field on the Setting type is unexported.
func SizeOfRawSetting(s Setting) int64 {
	if s.union == nil {
		return 0
	}
	return int64(len(s.union))
}

type SettingExtension interface {
	GetId() string
	GetIdentifier() string
	GetName() string
	GetExpireAfterMs() int64
	GetSpecificity() float64
	GetInputSignals() []OtelInputSignal
	GetInput() OtelInput
	GetVars() *[]OtelVariableMapping
}

func (m OtelComponentMapping) GetId() string {
	return m.Id
}

func (m OtelComponentMapping) GetIdentifier() string {
	return m.Identifier
}

func (m OtelComponentMapping) GetName() string {
	return m.Name
}

func (m OtelComponentMapping) GetExpireAfterMs() int64 {
	return m.ExpireAfterMs
}

func (m OtelComponentMapping) GetSpecificity() float64 {
	return m.Rank.Specificity
}

func (m OtelComponentMapping) GetInputSignals() []OtelInputSignal {
	return m.Input.Signal
}

func (m OtelComponentMapping) GetInput() OtelInput {
	return m.Input
}

func (m OtelComponentMapping) GetVars() *[]OtelVariableMapping {
	return m.Vars
}

func (m OtelRelationMapping) GetId() string {
	return m.Id
}

func (m OtelRelationMapping) GetIdentifier() string {
	return m.Identifier
}

func (m OtelRelationMapping) GetName() string {
	return m.Name
}

func (m OtelRelationMapping) GetExpireAfterMs() int64 {
	return m.ExpireAfterMs
}

func (m OtelRelationMapping) GetSpecificity() float64 {
	return 0
}

func (m OtelRelationMapping) GetInputSignals() []OtelInputSignal {
	return m.Input.Signal
}

func (m OtelRelationMapping) GetInput() OtelInput {
	return m.Input
}

func (m OtelRelationMapping) GetVars() *[]OtelVariableMapping {
	return m.Vars
}

func GetSettingType[T any]() (SettingType, error) {
	var zero T
	t := reflect.TypeOf(zero)

	switch t {
	case reflect.TypeOf(OtelComponentMapping{}):
		return SettingTypeOtelComponentMapping, nil
	case reflect.TypeOf(OtelRelationMapping{}):
		return SettingTypeOtelRelationMapping, nil
	default:
		return "", fmt.Errorf("unsupported type: %s", t.Name())
	}
}

// NewValueTagMapping and the other mapping constructors build the tag and property mapping unions.
func NewValueTagMapping(source OtelAnyExpression, target string) OtelTagMapping {
	var m OtelTagMapping
	mustSet(m.FromOtelValueMapping(OtelValueMapping{Source: source, Target: target}))
	return m
}

func NewEntriesTagMapping(source OtelAnyExpression, keyPattern, targetTemplate *string) OtelTagMapping {
	var m OtelTagMapping
	mustSet(m.FromOtelEntriesMapping(OtelEntriesMapping{Source: source, KeyPattern: keyPattern, TargetTemplate: targetTemplate}))
	return m
}

func NewValuePropertyMapping(source OtelAnyExpression, target string) OtelPropertyMapping {
	var m OtelPropertyMapping
	mustSet(m.FromOtelValueMapping(OtelValueMapping{Source: source, Target: target}))
	return m
}

func NewEntriesPropertyMapping(source OtelAnyExpression, keyPattern, targetTemplate *string) OtelPropertyMapping {
	var m OtelPropertyMapping
	mustSet(m.FromOtelEntriesMapping(OtelEntriesMapping{Source: source, KeyPattern: keyPattern, TargetTemplate: targetTemplate}))
	return m
}

// mustSet panics on the JSON encoding errors of the union setters, which cannot occur for these plain structs.
func mustSet(err error) {
	if err != nil {
		panic(err)
	}
}

// DeepCopy keeps the unexported union when the settings cache copies settings with github.com/mohae/deepcopy,
// which only copies exported fields.
func (t OtelTagMapping) DeepCopy() interface{} {
	return OtelTagMapping{union: bytes.Clone(t.union)}
}

func (t OtelPropertyMapping) DeepCopy() interface{} {
	return OtelPropertyMapping{union: bytes.Clone(t.union)}
}
