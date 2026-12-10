//nolint:testpackage
package internal

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/entityidentity"
	topostreamv1 "github.com/stackvista/sts-opentelemetry-collector/connector/topologyconnector/generated/topostream/topo_stream.v1"
	"github.com/stackvista/sts-opentelemetry-collector/extension/settingsproviderextension/generated/settingsproto"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap/zaptest"
	"gopkg.in/yaml.v3"
)

// This cross-repository experiment reads the actual pack instead of duplicating its CEL.
func TestEntityEventsStackPackFixtures(t *testing.T) {
	packDir := os.Getenv("ENTITY_EVENTS_STACKPACK_DIR")
	fixtureDir := os.Getenv("ENTITY_EVENTS_FIXTURE_DIR")
	if packDir == "" || fixtureDir == "" {
		t.Skip("set ENTITY_EVENTS_STACKPACK_DIR and ENTITY_EVENTS_FIXTURE_DIR for the local experiment")
	}
	var componentMapping settingsproto.OtelComponentMapping
	var relationMapping settingsproto.OtelRelationMapping
	loadExperimentMapping(t, packDir, "settings/component-mappings/entities.sty", &componentMapping)
	loadExperimentMapping(t, packDir, "settings/relation-mappings/relationships.sty", &relationMapping)
	ctx := context.Background()
	cache := makeMeteredCacheSettings(100, time.Minute)
	evaluator, err := NewCELEvaluator(ctx, cache)
	require.NoError(t, err)
	mapper := NewMapper(ctx, cache, cache)
	id := func(kind, key, value string) string {
		result, err := entityidentity.Identifier(kind, map[string]any{key: value})
		require.NoError(t, err)
		return result
	}
	podID := id("k8s.pod", "k8s.pod.uid", "pod-demo")
	namespaceID := id("k8s.namespace", "k8s.namespace.uid", "namespace-demo")
	nodeID := id("k8s.node", "k8s.node.uid", "node-demo")
	for _, tc := range []struct {
		file       string
		components int
		relations  int
		deletions  []string
	}{
		{file: "initial.json", components: 3, relations: 2},
		{file: "display-names.json", components: 6},
		{file: "updated.json", components: 3, relations: 1},
		{file: "no-relationships.json", components: 1},
		{file: "delete-pod.json", deletions: []string{podID}},
		{file: "upstream-namespace.yaml", components: 1},
	} {
		t.Run(tc.file, func(t *testing.T) {
			payload := readExperimentFile(t, fixtureDir, tc.file)
			if tc.file == "upstream-namespace.yaml" {
				var document map[string]any
				require.NoError(t, yaml.Unmarshal(payload, &document))
				converted, err := json.Marshal(document)
				require.NoError(t, err)
				payload = converted
			}
			logs, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(payload)
			require.NoError(t, err)
			results := ConvertLogToTopologyStreamMessage(ctx, zaptest.NewLogger(t), evaluator,
				NewNoopDeduplicator(), mapper, logs,
				[]settingsproto.OtelComponentMapping{componentMapping},
				[]settingsproto.OtelRelationMapping{relationMapping}, 1000, &noopMetrics{})
			components := map[string]*topostreamv1.TopologyStreamComponent{}
			var relations []*topostreamv1.TopologyStreamRelation
			var deletions []string
			for _, result := range results {
				if replacement := result.Message.GetTopologyStreamReplaceTopologySetData(); replacement != nil {
					require.Equal(t, "demo-observer", replacement.Publisher)
					require.NotEmpty(t, replacement.SetId)
					require.EqualValues(t, 900000, replacement.ExpiryIntervalMs)
					relations = append(relations, replacement.Relations...)
					continue
				}
				data := result.Message.GetTopologyStreamRepeatElementsData()
				require.NotNil(t, data)
				require.Empty(t, data.Errors)
				require.EqualValues(t, 900000, data.ExpiryIntervalMs)
				for _, component := range data.Components {
					components[component.ExternalId] = component
				}
				relations = append(relations, data.Relations...)
				deletions = append(deletions, data.DeleteComponentExternalIds...)
				require.Empty(t, data.DeleteRelationExternalIds)
			}
			require.Len(t, components, tc.components)
			require.Len(t, relations, tc.relations)
			require.ElementsMatch(t, tc.deletions, deletions)
			switch tc.file {
			case "initial.json":
				pod := components[podID]
				require.NotNil(t, pod)
				require.Equal(t, "checkout", pod.Name)
				require.Contains(t, experimentDescription(t, pod), "example.obsolete")
				require.Contains(t, experimentDescription(t, pod), "example.nested")
				require.Equal(t, "k8s.pod", pod.TypeName)
				require.Contains(t, pod.Tags, "otel.entity.type:k8s.pod")
				require.Contains(t, components[namespaceID].Tags, "k8s.namespace.phase:active")
				targets := make([]string, 0, len(relations))
				for _, relation := range relations {
					require.Equal(t, podID, relation.SourceIdentifier)
					targets = append(targets, relation.TargetIdentifier)
					require.NotNil(t, components[relation.TargetIdentifier])
				}
				require.ElementsMatch(t, []string{namespaceID, nodeID}, targets)
			case "display-names.json":
				for _, expected := range []struct{ kind, key, value, name string }{
					{"k8s.replicaset", "k8s.replicaset.uid", "names-workload", id("k8s.replicaset", "k8s.replicaset.uid", "names-workload")},
					{"container", "container.id", "names-container", id("container", "container.id", "names-container")},
					{"container", "container.id", "names-container-no-pod", id("container", "container.id", "names-container-no-pod")},
					{"custom.worker", "worker.id", "names-generic", "Worker 17"},
					{"custom.worker", "worker.id", "names-fallback", id("custom.worker", "worker.id", "names-fallback")},
					{"k8s.pod", "k8s.pod.uid", "names-precedence", "generic-name"},
				} {
					component := components[id(expected.kind, expected.key, expected.value)]
					require.NotNil(t, component)
					require.Equal(t, expected.name, component.Name)
					require.Equal(t, expected.kind, component.TypeName)
				}
			case "updated.json":
				require.NotNil(t, components[podID])
				require.Equal(t, "checkout-renamed", components[podID].Name)
				require.NotContains(t, experimentDescription(t, components[podID]), "example.obsolete")
				require.Equal(t, namespaceID, relations[0].TargetIdentifier)
			case "upstream-namespace.yaml":
				upstreamID := id("k8s.namespace", "k8s.namespace.uid", "entity-id")
				require.NotNil(t, components[upstreamID])
				require.Equal(t, "test-entities-ns", components[upstreamID].Name)
				require.Contains(t, components[upstreamID].Tags, "k8s.namespace.phase:active")
			}
		})
	}
}

// StackPack import converts shorthand CEL strings into settings-protocol expressions.
// Server validation separately exercises that import path; this adapter feeds the same CEL to the collector.
func loadExperimentMapping(t *testing.T, directory, relative string, mapping any) {
	t.Helper()
	payload := readExperimentFile(t, directory, relative)
	var document struct {
		Nodes []map[string]any `yaml:"nodes"`
	}
	require.NoError(t, yaml.Unmarshal(payload, &document))
	require.Len(t, document.Nodes, 1)
	node := document.Nodes[0]
	wrap := func(value any) any { return map[string]any{"expression": value} }
	var wrapInput func(map[string]any)
	wrapInput = func(input map[string]any) {
		for key, value := range input {
			if key == "condition" || key == "action" {
				input[key] = wrap(value)
			} else if nested, ok := value.(map[string]any); ok {
				wrapInput(nested)
			}
		}
	}
	input, ok := node["input"].(map[string]any)
	require.True(t, ok)
	wrapInput(input)
	variables, ok := node["vars"].([]any)
	require.True(t, ok)
	for _, variable := range variables {
		entry, ok := variable.(map[string]any)
		require.True(t, ok)
		entry["value"] = wrap(entry["value"])
	}
	var wrapOutput func(map[string]any)
	wrapOutput = func(output map[string]any) {
		for key, value := range output {
			switch value := value.(type) {
			case string:
				if key != "target" && key != "pattern" {
					output[key] = wrap(value)
				}
			case map[string]any:
				wrapOutput(value)
			case []any:
				for _, item := range value {
					entry, ok := item.(map[string]any)
					require.True(t, ok)
					wrapOutput(entry)
				}
			}
		}
	}
	output, ok := node["output"].(map[string]any)
	require.True(t, ok)
	wrapOutput(output)
	for _, field := range []string{"iterateOver", "setId"} {
		if expression, ok := node[field]; ok {
			node[field] = wrap(expression)
		}
	}
	node["id"] = node["identifier"]
	node["expireAfterMs"] = node["expireAfter"]
	payload, err := json.Marshal(node)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(payload, mapping))
}

func readExperimentFile(t *testing.T, directory, relative string) []byte {
	t.Helper()
	root, err := os.OpenRoot(directory)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	payload, err := root.ReadFile(relative)
	require.NoError(t, err)
	return payload
}

func experimentDescription(t *testing.T, component *topostreamv1.TopologyStreamComponent) map[string]any {
	t.Helper()
	entity, ok := component.ResourceDefinition.AsMap()["entity"].(map[string]any)
	require.True(t, ok)
	description, ok := entity["description"].(map[string]any)
	require.True(t, ok)
	return description
}

func TestEntityEventsGenericContract(t *testing.T) {
	packDir, fixtureDir := os.Getenv("ENTITY_EVENTS_STACKPACK_DIR"), os.Getenv("ENTITY_EVENTS_FIXTURE_DIR")
	if packDir == "" || fixtureDir == "" {
		t.Skip("requires local experiment StackPack and fixtures")
	}
	var mapping settingsproto.OtelComponentMapping
	loadExperimentMapping(t, packDir, "settings/component-mappings/entities.sty", &mapping)
	ctx := context.Background()
	cache := makeMeteredCacheSettings(100, time.Minute)
	evaluator, err := NewCELEvaluator(ctx, cache)
	require.NoError(t, err)
	mapper := NewMapper(ctx, cache, cache)
	for _, tc := range []struct {
		name      string
		body      any
		hasStatus bool
	}{
		{"structured status", map[string]any{"metadata": map[string]any{"name": "queue from body"}, "spec": map[string]any{"replicas": int64(2)}, "status": map[string]any{"phase": "Ready", "depth": int64(3)}}, true},
		{"empty status", map[string]any{"status": map[string]any{}}, false},
		{"scalar status", map[string]any{"status": "ready"}, false},
		{"text body", "free-form diagnostic text", false},
		{"list body", []any{"entry", int64(7), false, nil}, false},
		{"integer body", int64(42), false},
		{"double body", 1.5, false},
		{"boolean body", true, false},
		{"absent body", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(readExperimentFile(t, fixtureDir, "no-relationships.json"))
			require.NoError(t, err)
			record := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
			record.Attributes().PutStr("entity.type", "acme.queue")
			id := record.Attributes().PutEmptyMap("entity.id")
			id.PutStr("queue.id", "queue-17")
			description := map[string]any{"name": "orders", "region": "eu", "capacity": int64(7), "ratio": 1.5, "enabled": true, "nested": map[string]any{"mode": "kept in configuration"}, "list": []any{"a", "b"}, "null": nil, "stackpack": "spoof", "otel.entity.type": "spoof", "otel.entity.has-status": "spoof"}
			require.NoError(t, record.Attributes().PutEmptyMap("entity.description").FromRaw(description))
			if tc.body != nil {
				require.NoError(t, record.Body().FromRaw(tc.body))
			}
			results := ConvertLogToTopologyStreamMessage(ctx, zaptest.NewLogger(t), evaluator, NewNoopDeduplicator(), mapper, logs, []settingsproto.OtelComponentMapping{mapping}, nil, 1000, &noopMetrics{})
			require.Len(t, results, 1)
			data := results[0].Message.GetTopologyStreamRepeatElementsData()
			require.Empty(t, data.Errors)
			require.Len(t, data.Components, 1)
			c := data.Components[0]
			require.Equal(t, "acme.queue", c.TypeName)
			require.Equal(t, "orders", c.Name)
			require.Contains(t, c.Tags, "region:eu")
			require.Contains(t, c.Tags, "capacity:7")
			require.Contains(t, c.Tags, "ratio:1.5")
			require.Contains(t, c.Tags, "enabled:true")
			require.Contains(t, c.Tags, "stackpack:otel-entity-events")
			require.Contains(t, c.Tags, "otel.entity.type:acme.queue")
			require.NotContains(t, c.Tags, "stackpack:spoof")
			require.NotContains(t, c.Tags, "otel.entity.has-status:spoof")
			for _, tag := range c.Tags {
				require.NotContains(t, tag, "nested:")
				require.NotContains(t, tag, "list:")
				require.NotContains(t, tag, "null:")
			}
			assertExperimentJSON(t, description, experimentDescription(t, c))
			assertExperimentJSON(t, tc.body, c.ResourceDefinition.AsMap()["body"])
			if tc.hasStatus {
				require.Equal(t, "Ready", c.StatusData.AsMap()["phase"])
				require.Contains(t, c.Tags, "otel.entity.has-status:true")
			} else {
				require.Empty(t, c.StatusData.AsMap())
				require.Contains(t, c.Tags, "otel.entity.has-status:false")
			}
		})
	}
}

func assertExperimentJSON(t *testing.T, expected, actual any) {
	t.Helper()
	want, err := json.Marshal(expected)
	require.NoError(t, err)
	got, err := json.Marshal(actual)
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(got))
}

func TestEntityEventsDescriptionTagBudgets(t *testing.T) {
	packDir, fixtureDir := os.Getenv("ENTITY_EVENTS_STACKPACK_DIR"), os.Getenv("ENTITY_EVENTS_FIXTURE_DIR")
	if packDir == "" || fixtureDir == "" {
		t.Skip("requires local experiment StackPack and fixtures")
	}
	var mapping settingsproto.OtelComponentMapping
	loadExperimentMapping(t, packDir, "settings/component-mappings/entities.sty", &mapping)
	ctx := context.Background()
	cache := makeMeteredCacheSettings(100, time.Minute)
	evaluator, err := NewCELEvaluator(ctx, cache)
	require.NoError(t, err)
	mapper := NewMapper(ctx, cache, cache)
	for _, count := range []int{64, 65} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			logs, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(readExperimentFile(t, fixtureDir, "no-relationships.json"))
			require.NoError(t, err)
			record := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
			description := map[string]any{
				"": "empty key", strings.Repeat("k", 129): "long key",
				"long-value": strings.Repeat("v", 1025),
			}
			for i := range count {
				description["field-"+strconv.Itoa(i)] = "value"
			}
			require.NoError(t, record.Attributes().PutEmptyMap("entity.description").FromRaw(description))
			results := ConvertLogToTopologyStreamMessage(ctx, zaptest.NewLogger(t), evaluator, NewNoopDeduplicator(), mapper, logs, []settingsproto.OtelComponentMapping{mapping}, nil, 1000, &noopMetrics{})
			require.Len(t, results, 1)
			data := results[0].Message.GetTopologyStreamRepeatElementsData()
			require.Empty(t, data.Errors)
			require.Len(t, data.Components, 1)
			component := data.Components[0]
			assertExperimentJSON(t, description, experimentDescription(t, component))
			require.Contains(t, component.Tags, "otel.entity.description.tags-limited:"+strconv.FormatBool(count > 64))
			if count == 64 {
				require.Contains(t, component.Tags, "field-63:value")
			} else {
				require.NotContains(t, component.Tags, "field-0:value")
			}
			for _, tag := range component.Tags {
				require.False(t, strings.HasPrefix(tag, ":"))
				require.NotContains(t, tag, "long-value:")
				require.NotContains(t, tag, strings.Repeat("k", 129)+":")
			}
		})
	}
}

func TestEntityEventsGenericNames(t *testing.T) {
	packDir, fixtureDir := os.Getenv("ENTITY_EVENTS_STACKPACK_DIR"), os.Getenv("ENTITY_EVENTS_FIXTURE_DIR")
	if packDir == "" || fixtureDir == "" {
		t.Skip("requires local experiment StackPack and fixtures")
	}
	var mapping settingsproto.OtelComponentMapping
	loadExperimentMapping(t, packDir, "settings/component-mappings/entities.sty", &mapping)
	ctx := context.Background()
	cache := makeMeteredCacheSettings(100, time.Minute)
	evaluator, err := NewCELEvaluator(ctx, cache)
	require.NoError(t, err)
	mapper := NewMapper(ctx, cache, cache)
	for _, tc := range []struct {
		name            string
		description, id map[string]any
		body            any
		want            string
	}{
		{"description", map[string]any{"name": "generic", "acme.queue.name": "typed"}, map[string]any{"queue.id": "q"}, nil, "generic"},
		{"typed description", map[string]any{"name": "", "acme.queue.name": "typed"}, map[string]any{"queue.id": "q"}, nil, "typed"},
		{"body metadata", map[string]any{"name": int64(5)}, map[string]any{"queue.id": "q"}, map[string]any{"metadata": map[string]any{"name": "from body"}}, "from body"},
		{"identifying name", map[string]any{}, map[string]any{"acme.queue.name": "from id"}, nil, "from id"},
		{"canonical fallback", map[string]any{}, map[string]any{"queue.id": "q"}, nil, "urn:otel:entity:v1:acme.queue:queue.id=q"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(readExperimentFile(t, fixtureDir, "no-relationships.json"))
			require.NoError(t, err)
			record := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
			record.Attributes().PutStr("entity.type", "acme.queue")
			require.NoError(t, record.Attributes().PutEmptyMap("entity.id").FromRaw(tc.id))
			require.NoError(t, record.Attributes().PutEmptyMap("entity.description").FromRaw(tc.description))
			if tc.body != nil {
				require.NoError(t, record.Body().FromRaw(tc.body))
			}
			results := ConvertLogToTopologyStreamMessage(ctx, zaptest.NewLogger(t), evaluator, NewNoopDeduplicator(), mapper, logs, []settingsproto.OtelComponentMapping{mapping}, nil, 1000, &noopMetrics{})
			require.Len(t, results, 1)
			data := results[0].Message.GetTopologyStreamRepeatElementsData()
			require.Empty(t, data.Errors)
			require.Len(t, data.Components, 1)
			require.Equal(t, tc.want, data.Components[0].Name)
		})
	}
}

func TestEntityEventsOptionalKubernetesMapping(t *testing.T) {
	packDir, fixtureDir := os.Getenv("ENTITY_EVENTS_STACKPACK_DIR"), os.Getenv("ENTITY_EVENTS_FIXTURE_DIR")
	if packDir == "" || fixtureDir == "" {
		t.Skip("requires local experiment StackPacks and fixtures")
	}
	var base, specialized settingsproto.OtelComponentMapping
	loadExperimentMapping(t, packDir, "settings/component-mappings/entities.sty", &base)
	loadExperimentMapping(t, filepath.Join(packDir, "..", "otel-entity-events-kubernetes"), "settings/component-mappings/kubernetes.sty", &specialized)
	ctx := context.Background()
	cache := makeMeteredCacheSettings(100, time.Minute)
	evaluator, err := NewCELEvaluator(ctx, cache)
	require.NoError(t, err)
	mapper := NewMapper(ctx, cache, cache)
	logs, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(readExperimentFile(t, fixtureDir, "display-names.json"))
	require.NoError(t, err)
	results := ConvertLogToTopologyStreamMessage(ctx, zaptest.NewLogger(t), evaluator, NewNoopDeduplicator(), mapper, logs, []settingsproto.OtelComponentMapping{base, specialized}, nil, 1000, &noopMetrics{})
	contributions := map[string][]*topostreamv1.TopologyStreamComponent{}
	for _, result := range results {
		data := result.Message.GetTopologyStreamRepeatElementsData()
		require.Empty(t, data.Errors)
		for _, c := range data.Components {
			contributions[c.ExternalId] = append(contributions[c.ExternalId], c)
		}
	}
	for _, tc := range []struct {
		kind, key, value, name string
		count                  int
	}{
		{"k8s.replicaset", "k8s.replicaset.uid", "names-workload", "checkout-65bc", 2},
		{"container", "container.id", "names-container", "checkout-pod / api", 2},
		{"custom.worker", "worker.id", "names-generic", "Worker 17", 1},
	} {
		id, err := entityidentity.Identifier(tc.kind, map[string]any{tc.key: tc.value})
		require.NoError(t, err)
		require.Len(t, contributions[id], tc.count)
		names := make([]string, 0, tc.count)
		for _, c := range contributions[id] {
			names = append(names, c.Name)
		}
		require.Contains(t, names, tc.name)
	}
}
