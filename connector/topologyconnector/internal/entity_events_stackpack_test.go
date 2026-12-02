//nolint:testpackage
package internal

import (
	"context"
	"encoding/json"
	"os"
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
				require.Contains(t, pod.ResourceDefinition.AsMap(), "example.obsolete")
				require.Contains(t, pod.ResourceDefinition.AsMap(), "example.nested")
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
					{"k8s.replicaset", "k8s.replicaset.uid", "names-workload", "checkout-65bc"},
					{"container", "container.id", "names-container", "checkout-pod / api"},
					{"container", "container.id", "names-container-no-pod", "worker"},
					{"custom.worker", "worker.id", "names-generic", "Worker 17"},
					{"custom.worker", "worker.id", "names-fallback", id("custom.worker", "worker.id", "names-fallback")},
					{"k8s.pod", "k8s.pod.uid", "names-precedence", "own-pod"},
				} {
					component := components[id(expected.kind, expected.key, expected.value)]
					require.NotNil(t, component)
					require.Equal(t, expected.name, component.Name)
					require.Equal(t, expected.kind, component.TypeName)
				}
			case "updated.json":
				require.NotNil(t, components[podID])
				require.Equal(t, "checkout-renamed", components[podID].Name)
				require.NotContains(t, components[podID].ResourceDefinition.AsMap(), "example.obsolete")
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
				if key != "target" {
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
	if collection, ok := node["iterateOver"]; ok {
		node["iterateOver"] = wrap(collection)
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

func TestEntityEventsPodBodyProfile(t *testing.T) {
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
		name, profile string
		body          any
		accepted      bool
	}{
		{"supported", "k8s.pod.resource.v1", map[string]any{"apiVersion": "v1", "kind": "Pod", "spec": map[string]any{"nodeName": "worker"}, "status": map[string]any{"phase": "Running", "podIP": "10.0.0.1"}}, true},
		{"unmarked", "", map[string]any{"kind": "Pod", "apiVersion": "v1"}, false},
		{"unsupported", "future.v2", map[string]any{"kind": "Pod", "apiVersion": "v1"}, false},
		{"malformed", "k8s.pod.resource.v1", "not a resource", false},
		{"absent", "", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(readExperimentFile(t, fixtureDir, "no-relationships.json"))
			require.NoError(t, err)
			record := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
			if tc.profile != "" {
				record.Attributes().PutStr("suse.entity.body.profile", tc.profile)
			}
			if tc.body != nil {
				require.NoError(t, record.Body().FromRaw(tc.body))
			}
			results := ConvertLogToTopologyStreamMessage(ctx, zaptest.NewLogger(t), evaluator, NewNoopDeduplicator(), mapper, logs, []settingsproto.OtelComponentMapping{mapping}, nil, 1000, &noopMetrics{})
			require.Len(t, results, 1)
			data := results[0].Message.GetTopologyStreamRepeatElementsData()
			require.Empty(t, data.Errors)
			require.Len(t, data.Components, 1)
			component := data.Components[0]
			if tc.accepted {
				require.Equal(t, tc.body, component.ResourceDefinition.AsMap()["resource"])
				require.Equal(t, "Running", component.StatusData.AsMap()["phase"])
				require.Equal(t, "10.0.0.1", component.StatusData.AsMap()["podIP"])
				entity, ok := component.ResourceDefinition.AsMap()["entity"].(map[string]any)
				require.True(t, ok)
				require.Equal(t, map[string]any{"k8s.pod.uid": "pod-demo"}, entity["id"])
				require.Contains(t, component.Tags, "otel.entity.pod.has-resource-body:true")
			} else {
				require.Equal(t, map[string]any{"k8s.pod.name": "checkout"}, component.ResourceDefinition.AsMap())
				require.Empty(t, component.StatusData.AsMap())
				require.Contains(t, component.Tags, "otel.entity.pod.has-resource-body:false")
			}
		})
	}
}
