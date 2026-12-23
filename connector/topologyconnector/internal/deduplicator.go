package internal

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/metrics"
	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/types"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"go.uber.org/zap"
)

//nolint:gochecknoglobals
var separator = []byte{0}

// ExpressionRefReader a read-only interface, implicitly implemented by topologyconnector.ExpressionRefManager
type ExpressionRefReader interface {
	Current(signal settingsproto.OtelInputSignal, mappingIdentifier string) *types.ExpressionRefSummary
}

type Deduplicator interface {
	ShouldSend(
		mappingIdentifier string,
		signal settingsproto.OtelInputSignal,
		elementIdentifier string,
		evalCtx *ExpressionEvalContext,
		ttl time.Duration,
	) bool
	Invalidate(mappingIdentifier, elementIdentifier string)
}

type NoopDeduplicator struct{}

func NewNoopDeduplicator() *NoopDeduplicator {
	return &NoopDeduplicator{}
}

func (n *NoopDeduplicator) ShouldSend(
	_ string,
	_ settingsproto.OtelInputSignal,
	_ string,
	_ *ExpressionEvalContext,
	_ time.Duration,
) bool {
	return true
}

func (n *NoopDeduplicator) Invalidate(_, _ string) {}

type TopologyDeduplicator struct {
	logger *zap.Logger

	enabled         bool
	refreshFraction float64
	cacheTTL        time.Duration

	expressionRefReader ExpressionRefReader
	hasher              DedupHasher

	mu    sync.Mutex
	cache *metrics.MeteredCache[dedupKey, dedupEntry]
}

type dedupKey struct {
	mappingIdentifier string
	elementIdentifier string
}

type dedupEntry struct {
	contentHash string
	lastSent    time.Time
}

type DeduplicationConfig struct {
	Enabled         bool
	RefreshFraction float64
	CacheConfig     metrics.MeteredCacheSettings
}

func NewTopologyDeduplicator(
	ctx context.Context,
	logger *zap.Logger,
	dedupCfg DeduplicationConfig,
	expressionRefReader ExpressionRefReader,
) *TopologyDeduplicator {
	cache := metrics.NewCache[dedupKey, dedupEntry](ctx, dedupCfg.CacheConfig, nil)

	// same as validation done for DeduplicationSettings.RefreshFraction in config.go
	normalisedRefreshFraction := dedupCfg.RefreshFraction
	if normalisedRefreshFraction <= 0 {
		normalisedRefreshFraction = 0.5
	}
	if normalisedRefreshFraction > 1 {
		normalisedRefreshFraction = 1
	}

	return &TopologyDeduplicator{
		logger:              logger,
		enabled:             dedupCfg.Enabled,
		refreshFraction:     normalisedRefreshFraction,
		cacheTTL:            dedupCfg.CacheConfig.TTL,
		expressionRefReader: expressionRefReader,
		hasher:              &SignalMappingProjectionHasher{},
		cache:               cache,
	}
}

// ShouldSend suppresses repeats of the latest projected content for a mapped element.
// Each content change is sent, even if that content was previously observed.
// mappingTTL controls refreshes; cache eviction only causes an extra send.
func (d *TopologyDeduplicator) ShouldSend(
	mappingIdentifier string,
	signal settingsproto.OtelInputSignal,
	elementIdentifier string,
	evalCtx *ExpressionEvalContext,
	mappingTTL time.Duration,
) bool {
	if !d.enabled {
		return true
	}

	expressionRef := d.expressionRefReader.Current(signal, mappingIdentifier)
	if expressionRef == nil {
		return true
	}

	now := time.Now()
	refreshInterval := time.Duration(float64(mappingTTL) * d.refreshFraction)

	if d.cacheTTL > 0 && d.cacheTTL < refreshInterval { // cacheTTL == 0 means no eviction
		d.logger.Info(
			"Deduplication cache TTL may be too small to cover the effective deduplication window; "+
				"mapping might not benefit from deduplication",
			zap.String("mappingIdentifier", mappingIdentifier),
			zap.Duration("cacheTTL", d.cacheTTL),
			zap.Duration("mappingTTL", mappingTTL),
			zap.Duration("effectiveDedupWindow", refreshInterval),
		)
	}

	contentHash := d.hasher.ProjectionHash(mappingIdentifier, signal, evalCtx, expressionRef)
	key := dedupKey{mappingIdentifier: mappingIdentifier, elementIdentifier: elementIdentifier}

	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.cache.Get(key)
	if !ok || e.contentHash != contentHash || now.Sub(e.lastSent) >= refreshInterval {
		d.cache.Add(key, dedupEntry{contentHash: contentHash, lastSent: now})
		return true
	}
	return false
}

// Invalidate allows an identical state to recreate a deleted element immediately.
func (d *TopologyDeduplicator) Invalidate(mappingIdentifier, elementIdentifier string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cache.Remove(dedupKey{mappingIdentifier: mappingIdentifier, elementIdentifier: elementIdentifier})
}

type DedupHasher interface {
	// ProjectionHash hashes the inputs referenced by a mapping.
	ProjectionHash(
		mappingIdentifier string,
		signal settingsproto.OtelInputSignal,
		ctx *ExpressionEvalContext,
		ref *types.ExpressionRefSummary,
	) string
}

type SignalMappingProjectionHasher struct{}

// ProjectionHash computes a stable hash for the subset of signal data to deduplicate on.
func (s *SignalMappingProjectionHasher) ProjectionHash(
	mappingIdentifier string,
	signal settingsproto.OtelInputSignal,
	ctx *ExpressionEvalContext,
	ref *types.ExpressionRefSummary,
) string {
	h := xxhash.New()

	writeString(h, mappingIdentifier)
	writeString(h, string(signal))

	// Resource attributes (only referenced)
	if ctx.Resource != nil && ref != nil && ref.Resource.HasRefs() {
		hashSelectedEntityFields(h, ctx.Resource.ToMap(), ref.Resource, 'R')
	}
	mustWrite(h, separator)

	// Scope fields (only referenced)
	if ctx.Scope != nil && ref != nil && ref.Scope.HasRefs() {
		hashSelectedEntityFields(h, ctx.Scope.ToMap(), ref.Scope, 'C')
	}
	mustWrite(h, separator)

	// Datapoint attributes (only referenced)
	if ctx.Datapoint != nil && ref != nil && ref.Datapoint.HasRefs() {
		hashSelectedEntityFields(h, ctx.Datapoint.ToMap(), ref.Datapoint, 'D')
	}
	mustWrite(h, separator)

	// Span attributes (only referenced)
	if ctx.Span != nil && ref != nil && ref.Span.HasRefs() {
		hashSelectedEntityFields(h, ctx.Span.ToMap(), ref.Span, 'P')
	}
	mustWrite(h, separator)

	// Metric attributes (only referenced)
	if ctx.Metric != nil && ref != nil && ref.Metric.HasRefs() {
		hashSelectedEntityFields(h, ctx.Metric.ToMap(), ref.Metric, 'M')
	}
	mustWrite(h, separator)

	// Log attributes and body (only referenced)
	if ctx.Log != nil && ref != nil && ref.Log.HasRefs() {
		hashSelectedEntityFields(h, ctx.Log.ToMap(), ref.Log, 'L')
	}
	mustWrite(h, separator)

	return hex.EncodeToString(h.Sum(nil))
}

// hashSelectedEntityFields hashes selected fields from an entity map deterministically.
// Fields can be top-level (e.g., span.name, metric.unit) or nested under "attributes".
// The prefix helps distinguish field types in the hash (e.g., "span:name" vs "metric:name").
// Note: xxhash.Write() never returns an error, so we can safely ignore it.
func hashSelectedEntityFields(
	w io.Writer, entity map[string]any, entityRefSummary types.EntityRefSummary, prefix byte,
) {
	if entityRefSummary.All {
		mustWrite(w, []byte{prefix, '#'})
		canonicalHashValue(w, entity)
		return
	}

	// Full attribute map
	if entityRefSummary.AllAttributes {
		if attrsRaw, ok := entity["attributes"]; ok {
			if attrs, typeOk := attrsRaw.(map[string]any); typeOk {
				mustWrite(w, []byte{prefix, '*'})
				canonicalHashValue(w, attrs)
			}
		}
	}

	// Top-level fields
	for _, f := range entityRefSummary.FieldKeys {
		val, exists := entity[f]
		if !exists {
			continue
		}

		mustWrite(w, []byte{prefix, '.'})
		writeString(w, f)
		canonicalHashValue(w, val)
	}

	// Only hash individual attribute keys if AllAttributes is false
	if !entityRefSummary.AllAttributes {
		attrsRaw, ok := entity["attributes"]
		if !ok {
			return
		}
		attrs, ok := attrsRaw.(map[string]any)
		if !ok {
			return
		}

		for _, k := range entityRefSummary.AttributeKeys {
			val, exists := attrs[k]
			if !exists {
				continue
			}

			mustWrite(w, []byte{prefix, '@'})
			writeString(w, k)
			canonicalHashValue(w, val)
		}
	}
}

// canonicalHashValue walks v and writes a deterministic representation into hasher.
// Every value is written with its type and length, so distinct inputs cannot produce the same byte stream.
// Note: xxhash.Write() never returns an error, so we can safely ignore it.
func canonicalHashValue(h io.Writer, v any) {
	switch t := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		mustWrite(h, []byte{'M'})
		writeUint64(h, uint64(len(keys)))
		for _, k := range keys {
			writeString(h, k)
			canonicalHashValue(h, t[k])
		}
	case []any:
		mustWrite(h, []byte{'A'})
		writeUint64(h, uint64(len(t)))
		for _, it := range t {
			canonicalHashValue(h, it)
		}
	case string:
		mustWrite(h, []byte{'S'})
		writeString(h, t)
	case []byte:
		mustWrite(h, []byte{'B'})
		writeUint64(h, uint64(len(t)))
		mustWrite(h, t)
	case bool:
		if t {
			mustWrite(h, []byte{'T'})
		} else {
			mustWrite(h, []byte{'F'})
		}
	case int:
		canonicalHashValue(h, int64(t))
	case int32:
		canonicalHashValue(h, int64(t))
	case int64:
		mustWrite(h, []byte{'I'})
		writeInt64(h, t)
	case uint:
		canonicalHashValue(h, uint64(t))
	case uint32:
		canonicalHashValue(h, uint64(t))
	case uint64:
		mustWrite(h, []byte{'U'})
		writeUint64(h, t)
	case float32:
		canonicalHashValue(h, float64(t))
	case float64:
		// Use IEEE 754 bits for determinism
		bits := math.Float64bits(t)
		canonicalHashValue(h, bits)
	case nil:
		mustWrite(h, []byte{'N'})
	default:
		// Fallback for unexpected types
		mustWrite(h, []byte{'X'})
		writeString(h, fmt.Sprintf("%v", t))
	}
}

func writeInt64(w io.Writer, n int64) {
	var buf [8]byte
	//nolint:gosec
	binary.LittleEndian.PutUint64(buf[:], uint64(n))
	_, _ = w.Write(buf[:])
}

func writeString(w io.Writer, s string) {
	writeUint64(w, uint64(len(s)))
	mustWrite(w, []byte(s))
}

func writeUint64(w io.Writer, n uint64) {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], n)
	_, _ = w.Write(buf[:])
}

// mustWrite writes b to w and panics on error.
//
// Note: xxhash.Write() never returns an error, so we can safely ignore it. Also, doing it this way avoids lint errors.
func mustWrite(x io.Writer, b []byte) {
	//nolint:errcheck
	x.Write(b)
}
