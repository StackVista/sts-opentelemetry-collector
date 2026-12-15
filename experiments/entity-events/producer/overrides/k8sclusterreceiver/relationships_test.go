// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package k8sclusterreceiver

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver/internal/gvk"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver/internal/metadata"
)

func TestRelationshipProducerLifecycle(t *testing.T) {
	setEntityEventsSpecificationFeatureGate(t, true)
	store := metadata.NewStore()
	nodes := cache.NewStore(cache.MetaNamespaceKeyFunc)
	namespaces := cache.NewStore(cache.MetaNamespaceKeyFunc)
	store.Setup(gvk.Node, metadata.ClusterWideInformerKey, nodes)
	store.Setup(gvk.Namespace, metadata.ClusterWideInformerKey, namespaces)
	sink := new(consumertest.LogsSink)
	watcher := newResourceWatcher(receivertest.NewNopSettings(metadata.Type), &Config{
		MetadataCollectionInterval: 5 * time.Minute,
	}, store)
	watcher.entityLogConsumer = sink
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "example", Namespace: "example", UID: "pod-uid",
			OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", UID: "rs-uid"}},
		},
		Spec: corev1.PodSpec{NodeName: "worker"},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name: "app", ContainerID: "containerd://container-id", Image: "example.org/app:latest",
		}}},
	}
	readRelationships := func(kind string) []any {
		t.Helper()
		for _, logs := range sink.AllLogs() {
			records := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
			for i := 0; i < records.Len(); i++ {
				record := records.At(i)
				value, _ := record.Attributes().Get("entity.type")
				if value.Str() == kind {
					require.Equal(t, "entity.state", record.EventName())
					interval, _ := record.Attributes().Get("entity.report.interval")
					require.Equal(t, int64(300), interval.Int())
					relationships, found := record.Attributes().Get("entity.relationships")
					if !found {
						return nil
					}
					return relationships.Slice().AsRaw()
				}
			}
		}
		t.Fatalf("entity not emitted: %s", kind)
		return nil
	}
	rel := func(kind, target, key, uid string) any {
		return map[string]any{
			"relationship.type": kind, "entity.type": target, "entity.id": map[string]any{key: uid},
		}
	}
	owner := rel("part_of", "k8s.replicaset", "k8s.replicaset.uid", "rs-uid")
	watcher.syncMetadataUpdate(nil, watcher.objMetadata(pod))
	require.Equal(t, []any{owner}, readRelationships("k8s.pod"))
	require.Equal(t, []any{rel("part_of", "k8s.pod", "k8s.pod.uid", "pod-uid")}, readRelationships("container"))

	require.NoError(t, namespaces.Add(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "example", UID: "namespace-uid"}}))
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", UID: "node-uid"}}
	require.NoError(t, nodes.Add(node))
	sink.Reset()
	current := watcher.objMetadata(pod)
	watcher.syncMetadataUpdate(current, current)
	require.ElementsMatch(t, []any{
		owner,
		rel("part_of", "k8s.namespace", "k8s.namespace.uid", "namespace-uid"),
		rel("scheduled_on", "k8s.node", "k8s.node.uid", "node-uid"),
	}, readRelationships("k8s.pod"), "periodic state resolves targets discovered later")

	node = node.DeepCopy()
	node.UID = "replacement-node-uid"
	require.NoError(t, nodes.Update(node))
	sink.Reset()
	current = watcher.objMetadata(pod)
	watcher.syncMetadataUpdate(nil, current)
	require.Contains(t, readRelationships("k8s.pod"),
		rel("scheduled_on", "k8s.node", "k8s.node.uid", "replacement-node-uid"))

	pod = pod.DeepCopy()
	pod.OwnerReferences = nil
	pod.Spec.NodeName = ""
	require.NoError(t, namespaces.Delete(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "example"}}))
	sink.Reset()
	next := watcher.objMetadata(pod)
	watcher.syncMetadataUpdate(current, next)
	require.Empty(t, readRelationships("k8s.pod"), "removed relationships must not persist in the next state")

	sink.Reset()
	watcher.syncMetadataUpdate(next, nil)
	require.Equal(t, 2, sink.LogRecordCount())
	for _, logs := range sink.AllLogs() {
		records := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
		for i := 0; i < records.Len(); i++ {
			require.Equal(t, "entity.delete", records.At(i).EventName())
			_, found := records.At(i).Attributes().Get("entity.relationships")
			require.False(t, found)
		}
	}
}
