package clickhousestsexporter

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stackvista/sts-opentelemetry-collector/exporter/clickhousestsexporter/logfields"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

// Column order follows StackState's generated otel_spans_schema.sql. The backend owns DDL and TTLs.
const insertTypedSpansSQL = `INSERT INTO otel_traces_v1 (
	Timestamp, ResourceRef, TraceId, SpanId, ParentSpanId, TraceState, SpanName, SpanKind,
	ServiceName, ScopeName, ScopeVersion, ScopeStrings, ScopeInts, ScopeDoubles, ScopeBools, ScopeOther,
	Strings, Ints, Doubles, Bools, Other, Duration, StatusCode, StatusMessage, SpanParentType,
	Events.Timestamp, Events.Name, Events.Attributes, Links.TraceId, Links.SpanId, Links.TraceState,
	Links.Attributes, AuthScope)`

const insertTypedSpanResourcesSQL = `INSERT INTO %s
	(Timestamp, ResourceRef, Strings, Ints, Doubles, Bools, Other, AuthScope)`

type typedTracesExporter struct {
	resourceInsertSQL string
	logger            *zap.Logger
	router            *shardRouter[typedSpanRow]
	conn              driver.Conn
	writtenResources  *lru.Cache[uuid.UUID, spanResourceVersion]
}

type spanResourceVersion struct {
	writtenAt time.Time
	timestamp time.Time
}

func newTypedTracesExporter(cfg *Config, logger *zap.Logger) (*typedTracesExporter, error) {
	conn, err := newClickhouseConn(cfg)
	if err != nil {
		return nil, err
	}
	cache, err := lru.New[uuid.UUID, spanResourceVersion](logsResourceCacheSize)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	exp := &typedTracesExporter{
		logger:            logger,
		conn:              conn,
		writtenResources:  cache,
		resourceInsertSQL: fmt.Sprintf(insertTypedSpanResourcesSQL, cfg.resourceTable("otel_resources_v1")),
	}
	if cfg.ShardCluster != "" {
		exp.router, err = newShardRouter(cfg, conn, logger,
			func(row *typedSpanRow) pcommon.TraceID { return row.span.TraceID() }, exp.writeSpans)
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	return exp, nil
}

type spanResourceModel struct {
	ref             uuid.UUID
	attributes      logfields.Attributes
	authScope       []string
	serviceName     string
	latestSpanStart time.Time
}

func newSpanResourceModel(resource pcommon.Resource) (*spanResourceModel, error) {
	attrs, err := logfields.EncodeAttributes(resource.Attributes())
	if err != nil {
		return nil, err
	}
	serviceName := ""
	if service, exists := resource.Attributes().Get("service.name"); exists {
		serviceName = service.Str()
	}
	return &spanResourceModel{
		ref:        logfields.ResourceRefInDomain(resource.Attributes(), attrs, "otel.spans.resource.v1"),
		attributes: attrs, authScope: logfields.AuthScope(resource.Attributes()), serviceName: serviceName,
	}, nil
}

type typedSpanRow struct {
	source          recordPosition
	span            ptrace.Span
	resource        *spanResourceModel
	scope           pcommon.InstrumentationScope
	scopeAttributes logfields.Attributes
	attributes      logfields.Attributes
	events          spanEvents
	links           spanLinks
}

type spanEvents struct {
	times      []time.Time
	names      []string
	attributes []map[string]string
}

type spanLinks struct {
	traceIDs, spanIDs, traceStates []string
	attributes                     []map[string]string
}

func spanDetailAttributes(attrs pcommon.Map) (map[string]string, error) {
	result := make(map[string]string, attrs.Len())
	var err error
	attrs.Range(func(key string, value pcommon.Value) bool {
		if _, exists := result[key]; exists {
			err = fmt.Errorf("duplicate attribute key %q", key)
			return false
		}
		// Event/link maps retain the legacy API text; only typed attribute maps use AnyValue carriers.
		result[key] = value.AsString()
		return true
	})
	return result, err
}

func typedSpanEvents(events ptrace.SpanEventSlice) (spanEvents, error) {
	result := spanEvents{
		times: make([]time.Time, 0, events.Len()), names: make([]string, 0, events.Len()),
		attributes: make([]map[string]string, 0, events.Len()),
	}
	for i := 0; i < events.Len(); i++ {
		event := events.At(i)
		attrs, err := spanDetailAttributes(event.Attributes())
		if err != nil {
			return spanEvents{}, fmt.Errorf("event %d: %w", i, err)
		}
		result.times = append(result.times, event.Timestamp().AsTime())
		result.names = append(result.names, event.Name())
		result.attributes = append(result.attributes, attrs)
	}
	return result, nil
}

func typedSpanLinks(links ptrace.SpanLinkSlice) (spanLinks, error) {
	result := spanLinks{
		traceIDs: make([]string, 0, links.Len()), spanIDs: make([]string, 0, links.Len()),
		traceStates: make([]string, 0, links.Len()), attributes: make([]map[string]string, 0, links.Len()),
	}
	for i := 0; i < links.Len(); i++ {
		link := links.At(i)
		attrs, err := spanDetailAttributes(link.Attributes())
		if err != nil {
			return spanLinks{}, fmt.Errorf("link %d: %w", i, err)
		}
		traceID, spanID := link.TraceID(), link.SpanID()
		result.traceIDs = append(result.traceIDs, string(traceID[:]))
		result.spanIDs = append(result.spanIDs, string(spanID[:]))
		result.traceStates = append(result.traceStates, link.TraceState().AsRaw())
		result.attributes = append(result.attributes, attrs)
	}
	return result, nil
}

func newTypedSpanRow(
	span ptrace.Span,
	resource *spanResourceModel,
	scope pcommon.InstrumentationScope,
	scopeAttributes logfields.Attributes,
) (typedSpanRow, error) {
	attrs, err := logfields.EncodeAttributes(span.Attributes())
	if err != nil {
		return typedSpanRow{}, err
	}
	events, err := typedSpanEvents(span.Events())
	if err != nil {
		return typedSpanRow{}, err
	}
	links, err := typedSpanLinks(span.Links())
	if err != nil {
		return typedSpanRow{}, err
	}
	return typedSpanRow{
		span: span, resource: resource, scope: scope, scopeAttributes: scopeAttributes,
		attributes: attrs, events: events, links: links,
	}, nil
}

type spanRowsResult struct {
	rows      []typedSpanRow
	resources []*spanResourceModel
	rejected  ptrace.Traces
	err       error
}

//nolint:dupl // Logs and traces have distinct pdata group types.
func (result *spanRowsResult) reject(td ptrace.Traces, resourceIndex, scopeIndex, spanIndex int, err error) {
	result.err = errors.Join(result.err, err)
	resource := td.ResourceSpans().At(resourceIndex)
	target := result.rejected.ResourceSpans().AppendEmpty()
	if scopeIndex < 0 {
		resource.CopyTo(target)
		return
	}
	resource.Resource().CopyTo(target.Resource())
	target.SetSchemaUrl(resource.SchemaUrl())
	scope := resource.ScopeSpans().At(scopeIndex)
	targetScope := target.ScopeSpans().AppendEmpty()
	if spanIndex < 0 {
		scope.CopyTo(targetScope)
		return
	}
	scope.Scope().CopyTo(targetScope.Scope())
	targetScope.SetSchemaUrl(scope.SchemaUrl())
	scope.Spans().At(spanIndex).CopyTo(targetScope.Spans().AppendEmpty())
}

func typedSpanRows(td ptrace.Traces) spanRowsResult {
	result := spanRowsResult{rows: make([]typedSpanRow, 0, td.SpanCount()), rejected: ptrace.NewTraces()}
	seen := make(map[uuid.UUID]*spanResourceModel, td.ResourceSpans().Len())
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		resourceSpans := td.ResourceSpans().At(i)
		if resourceSpans.ScopeSpans().Len() == 0 {
			continue
		}
		resource, err := newSpanResourceModel(resourceSpans.Resource())
		if err != nil {
			result.reject(td, i, -1, -1, fmt.Errorf("resource group %d: %w", i, err))
			continue
		}
		existing, hasAcceptedSpan := seen[resource.ref]
		if hasAcceptedSpan {
			resource = existing
		}
		for j := 0; j < resourceSpans.ScopeSpans().Len(); j++ {
			scopeSpans := resourceSpans.ScopeSpans().At(j)
			scope := scopeSpans.Scope()
			scopeAttrs, err := logfields.EncodeAttributes(scope.Attributes())
			if err != nil {
				result.reject(td, i, j, -1, fmt.Errorf("resource group %d scope %d: %w", i, j, err))
				continue
			}
			for k := 0; k < scopeSpans.Spans().Len(); k++ {
				row, err := newTypedSpanRow(scopeSpans.Spans().At(k), resource, scope, scopeAttrs)
				if err != nil {
					result.reject(td, i, j, k, fmt.Errorf("resource group %d scope %d span %d: %w", i, j, k, err))
					continue
				}
				if !hasAcceptedSpan {
					result.resources = append(result.resources, resource)
					seen[resource.ref] = resource
					hasAcceptedSpan = true
				}
				if start := row.span.StartTimestamp().AsTime(); start.After(resource.latestSpanStart) {
					resource.latestSpanStart = start
				}
				row.source = recordPosition{i, j, k}
				result.rows = append(result.rows, row)
			}
		}
	}
	return result
}

func (e *typedTracesExporter) push(ctx context.Context, td ptrace.Traces) error {
	result := typedSpanRows(td)
	var rejection error
	if result.err != nil {
		rejection = consumererror.NewTraces(consumererror.NewPermanent(result.err), result.rejected)
	}
	if len(result.rows) == 0 {
		return rejection
	}
	// The two tables are not transactional. Acknowledge metadata before publishing facts.
	batch := rowBatch[typedSpanRow]{rows: result.rows}
	var writeErr error
	if err := e.insertResources(ctx, result.resources); err != nil {
		writeErr = fmt.Errorf("insert span resources: %w", err)
	} else if e.router != nil {
		batch, writeErr = e.router.push(ctx, result.rows)
	} else {
		writeErr = e.writeSpans(ctx, e.conn, batch)
	}
	if writeErr == nil {
		return rejection
	}
	if rejection != nil {
		e.logger.Warn("Dropping invalid span records", zap.Int("records", result.rejected.SpanCount()), zap.Error(result.err))
	} else if batch.indexes == nil {
		return writeErr
	}
	return consumererror.NewTraces(writeErr, retryTraces(td, batch))
}

func (e *typedTracesExporter) insertResources(ctx context.Context, resources []*spanResourceModel) error {
	type resourceWrite struct {
		resource  *spanResourceModel
		timestamp time.Time
	}

	now := time.Now()
	pending := make([]resourceWrite, 0, len(resources))
	for _, resource := range resources {
		version, cached := e.writtenResources.Get(resource.ref)
		// Regular spans are covered by the resource TTL margin between hourly refreshes.
		extendsFutureCoverage := resource.latestSpanStart.After(now) && resource.latestSpanStart.After(version.timestamp)
		if cached && now.Sub(version.writtenAt) < logsResourceRefreshInterval && !extendsFutureCoverage {
			continue
		}
		timestamp := now
		if resource.latestSpanStart.After(timestamp) {
			timestamp = resource.latestSpanStart
		}
		if version.timestamp.After(timestamp) {
			timestamp = version.timestamp
		}
		pending = append(pending, resourceWrite{resource: resource, timestamp: timestamp})
	}
	if len(pending) == 0 {
		return nil
	}
	batch, err := e.conn.PrepareBatch(ctx, e.resourceInsertSQL)
	if err != nil {
		return fmt.Errorf("prepare resources: %w", err)
	}
	for _, write := range pending {
		resource := write.resource
		attrs := resource.attributes
		if err := batch.Append(
			write.timestamp, resource.ref, attrs.Strings, attrs.Ints, attrs.Doubles, attrs.Bools, attrs.Other,
			resource.authScope,
		); err != nil {
			_ = batch.Abort()
			return fmt.Errorf("append resource: %w", err)
		}
	}
	if err := batch.Send(); err != nil {
		return fmt.Errorf("send resources: %w", err)
	}
	for _, write := range pending {
		e.writtenResources.Add(write.resource.ref, spanResourceVersion{writtenAt: now, timestamp: write.timestamp})
	}
	return nil
}

func (e *typedTracesExporter) writeSpans(ctx context.Context, conn driver.Conn, rows rowBatch[typedSpanRow]) error {
	batch, err := conn.PrepareBatch(ctx, insertTypedSpansSQL)
	if err != nil {
		return fmt.Errorf("prepare typed spans: %w", err)
	}
	for row := range rows.all {
		span, resource, scope, attrs := row.span, row.resource, row.scopeAttributes, row.attributes
		traceID, spanID, parentID := span.TraceID(), span.SpanID(), span.ParentSpanID()
		if err := batch.Append(
			span.StartTimestamp().AsTime(), resource.ref, string(traceID[:]), string(spanID[:]), string(parentID[:]),
			span.TraceState().AsRaw(), span.Name(), strings.ToLower(span.Kind().String()),
			resource.serviceName, row.scope.Name(), row.scope.Version(),
			scope.Strings, scope.Ints, scope.Doubles, scope.Bools, scope.Other,
			attrs.Strings, attrs.Ints, attrs.Doubles, attrs.Bools, attrs.Other,
			span.EndTimestamp().AsTime().Sub(span.StartTimestamp().AsTime()).Nanoseconds(),
			strings.ToLower(span.Status().Code().String()), span.Status().Message(), getSpanParentType(span),
			row.events.times, row.events.names, row.events.attributes,
			row.links.traceIDs, row.links.spanIDs, row.links.traceStates, row.links.attributes, resource.authScope,
		); err != nil {
			_ = batch.Abort()
			return fmt.Errorf("append typed span: %w", err)
		}
	}
	if err := batch.Send(); err != nil {
		return fmt.Errorf("send typed spans: %w", err)
	}
	return nil
}
