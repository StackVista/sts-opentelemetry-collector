package clickhousestsexporter

import (
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

type recordPosition struct{ resource, scope, record int }

//nolint:dupl // Logs and spans have distinct pdata group types.
func retryLogs(src plog.Logs, failed rowBatch[logRow]) plog.Logs {
	dst := plog.NewLogs()
	resources := make(map[int]plog.ResourceLogs)
	scopes := make(map[[2]int]plog.ScopeLogs)
	for row := range failed.all {
		p := row.source
		res := src.ResourceLogs().At(p.resource)
		target, ok := resources[p.resource]
		if !ok {
			target = dst.ResourceLogs().AppendEmpty()
			res.Resource().CopyTo(target.Resource())
			target.SetSchemaUrl(res.SchemaUrl())
			resources[p.resource] = target
		}
		scope := res.ScopeLogs().At(p.scope)
		key := [2]int{p.resource, p.scope}
		targetScope, ok := scopes[key]
		if !ok {
			targetScope = target.ScopeLogs().AppendEmpty()
			scope.Scope().CopyTo(targetScope.Scope())
			targetScope.SetSchemaUrl(scope.SchemaUrl())
			scopes[key] = targetScope
		}
		scope.LogRecords().At(p.record).CopyTo(targetScope.LogRecords().AppendEmpty())
	}
	return dst
}

//nolint:dupl // Logs and spans have distinct pdata group types.
func retryTraces(src ptrace.Traces, failed rowBatch[typedSpanRow]) ptrace.Traces {
	dst := ptrace.NewTraces()
	resources := make(map[int]ptrace.ResourceSpans)
	scopes := make(map[[2]int]ptrace.ScopeSpans)
	for row := range failed.all {
		p := row.source
		res := src.ResourceSpans().At(p.resource)
		target, ok := resources[p.resource]
		if !ok {
			target = dst.ResourceSpans().AppendEmpty()
			res.Resource().CopyTo(target.Resource())
			target.SetSchemaUrl(res.SchemaUrl())
			resources[p.resource] = target
		}
		scope := res.ScopeSpans().At(p.scope)
		key := [2]int{p.resource, p.scope}
		targetScope, ok := scopes[key]
		if !ok {
			targetScope = target.ScopeSpans().AppendEmpty()
			scope.Scope().CopyTo(targetScope.Scope())
			targetScope.SetSchemaUrl(scope.SchemaUrl())
			scopes[key] = targetScope
		}
		scope.Spans().At(p.record).CopyTo(targetScope.Spans().AppendEmpty())
	}
	return dst
}
