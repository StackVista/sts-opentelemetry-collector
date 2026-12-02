package clickhousestsexporter

import (
	"hash/maphash"
	"math"

	"github.com/google/uuid"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatautil"
	"github.com/stackvista/sts-opentelemetry-collector/exporter/clickhousestsexporter/logfields"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

type logResourceModel struct {
	resourceRef uuid.UUID
	attributes  logfields.Attributes
	authScope   []string
	serviceName string
}

type cachedLogResource struct {
	attributes pcommon.Map
	model      *logResourceModel
}

type logResourceModels struct {
	seed    maphash.Seed
	entries map[uint64]cachedLogResource
	lookups int
	hits    int
}

const logResourceCacheSampleSize = 128

func newLogResourceModels() *logResourceModels {
	return &logResourceModels{seed: maphash.MakeSeed(), entries: make(map[uint64]cachedLogResource)}
}

func (models *logResourceModels) get(resource pcommon.Resource) (*logResourceModel, error) {
	if models == nil || models.entries == nil {
		return newLogResourceModel(resource)
	}
	attrs := resource.Attributes()
	hash := models.fingerprint(attrs)
	// Compare from the validated map so duplicate incoming keys cannot hit the cache.
	if cached, found := models.entries[hash]; found && equalLogResourceAttributes(cached, attrs) {
		models.sample(true)
		return cached.model, nil
	}
	model, err := newLogResourceModel(resource)
	if err != nil {
		return nil, err
	}
	models.entries[hash] = cachedLogResource{attributes: attrs, model: model}
	models.sample(false)
	return model, nil
}

func (models *logResourceModels) sample(hit bool) {
	if models.lookups >= logResourceCacheSampleSize {
		return
	}
	models.lookups++
	if hit {
		models.hits++
	}
	// Stop paying lookup costs when the first groups show little resource reuse.
	if models.lookups == logResourceCacheSampleSize && models.hits < logResourceCacheSampleSize/4 {
		models.entries = nil
	}
}

// This lookup key does not change the canonical ResourceRef hash.
func (models *logResourceModels) fingerprint(attrs pcommon.Map) uint64 {
	var hash uint64
	attrs.Range(func(key string, value pcommon.Value) bool {
		entry := struct {
			key, text string
			number    uint64
			kind      pcommon.ValueType
		}{key: key, kind: value.Type()}
		switch value.Type() {
		case pcommon.ValueTypeStr:
			entry.text = value.Str()
		case pcommon.ValueTypeInt:
			entry.number = maphash.Comparable(models.seed, value.Int())
		case pcommon.ValueTypeDouble:
			entry.number = math.Float64bits(value.Double())
		case pcommon.ValueTypeBool:
			if value.Bool() {
				entry.number = 1
			}
		case pcommon.ValueTypeBytes:
			entry.number = maphash.Bytes(models.seed, value.Bytes().AsRaw())
		case pcommon.ValueTypeMap, pcommon.ValueTypeSlice:
			entry.number = maphash.Comparable(models.seed, pdatautil.ValueHash(value))
		case pcommon.ValueTypeEmpty:
		}
		hash += maphash.Comparable(models.seed, entry)
		return true
	})
	return hash
}

func equalLogResourceAttributes(cached cachedLogResource, attrs pcommon.Map) bool {
	if !cached.attributes.Equal(attrs) {
		return false
	}
	equal := true
	attrs.Range(func(key string, value pcommon.Value) bool {
		if value.Type() == pcommon.ValueTypeMap || value.Type() == pcommon.ValueTypeSlice {
			// Map.Equal ignores duplicate nested keys; preserve their encoded values.
			encoded, err := logfields.EncodeAnyValue(value)
			equal = err == nil && encoded == cached.model.attributes.Other[key]
		}
		return equal
	})
	return equal
}

func newLogResourceModel(resource pcommon.Resource) (*logResourceModel, error) {
	attributes, err := logfields.EncodeAttributes(resource.Attributes())
	if err != nil {
		return nil, err
	}
	attrs, serviceName, err := logfields.NormalizeResource(resource.Attributes())
	if err != nil {
		return nil, err
	}
	attributes.Strings["service.name"] = serviceName
	ref := logfields.ResourceRef(attrs, attributes)
	return &logResourceModel{
		resourceRef: ref,
		attributes:  attributes,
		authScope:   attributesToAuthScope(attrs),
		serviceName: serviceName,
	}, nil
}
