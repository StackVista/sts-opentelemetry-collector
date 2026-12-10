// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package k8sclusterreceiver

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver/receivertest"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver/internal/metadata"
)

func TestPodResourceBodyThroughCacheAndEvent(t *testing.T) {
	setEntityEventsSpecificationFeatureGate(t, true)
	sink := new(consumertest.LogsSink)
	watcher := newResourceWatcher(receivertest.NewNopSettings(metadata.Type), &Config{
		EmitPodResourceBody: true, MetadataCollectionInterval: 5 * time.Minute,
	}, metadata.NewStore())
	watcher.entityLogConsumer = sink
	original := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "example", Namespace: "example", UID: "pod-uid",
			Annotations: map[string]string{"private": "sensitive-value"}},
		Spec: corev1.PodSpec{NodeName: "worker", ServiceAccountName: "app", Containers: []corev1.Container{{
			Name: "app", Image: "example.org/app:v1", Command: []string{"sensitive-value"},
			Env:       []corev1.EnvVar{{Name: "CREDENTIAL", Value: "sensitive-value"}},
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}},
		}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, Message: "sensitive-value"}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "app", ContainerID: "containerd://container-id", Ready: true, RestartCount: 2,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "Example", Message: "sensitive-value"}}}}},
	}
	cached, err := watcher.transformObject(original)
	require.NoError(t, err)
	previous := watcher.objMetadata(cached)
	watcher.syncMetadataUpdate(nil, previous)
	readPod := func() plog.LogRecord {
		t.Helper()
		for _, logs := range sink.AllLogs() {
			records := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
			for i := 0; i < records.Len(); i++ {
				record := records.At(i)
				kind, _ := record.Attributes().Get("entity.type")
				if kind.Str() == "k8s.pod" {
					return record
				}
				require.Equal(t, "Empty", record.Body().Type().String(), "containers do not inherit their pod's body")
			}
		}
		t.Fatal("pod event missing")
		return plog.LogRecord{}
	}
	event := readPod()
	require.Equal(t, "entity.state", event.EventName())
	profile, ok := event.Attributes().Get("suse.entity.body.profile")
	require.True(t, ok)
	require.Equal(t, "k8s.pod.resource.v1", profile.Str())
	body := event.Body().Map().AsRaw()
	require.Equal(t, "Pod", body["kind"])
	require.Equal(t, "v1", body["apiVersion"])
	status := body["status"].(map[string]any)
	require.Equal(t, "10.0.0.1", status["podIP"])
	containers := status["containerStatuses"].([]any)
	require.EqualValues(t, 2, containers[0].(map[string]any)["restartCount"])
	definition := body["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
	require.Equal(t, "example.org/app:v1", definition["image"])
	require.Equal(t, "100m", definition["resources"].(map[string]any)["requests"].(map[string]any)["cpu"])
	require.NotContains(t, event.Body().AsString(), "sensitive-value")
	require.Equal(t, "sensitive-value", original.Spec.Containers[0].Env[0].Value)

	sink.Reset()
	updated := original.DeepCopy()
	updated.Status.PodIP = ""
	updated.Status.ContainerStatuses[0].Ready = false
	updated.Status.ContainerStatuses[0].RestartCount = 3
	cached, err = watcher.transformObject(updated)
	require.NoError(t, err)
	current := watcher.objMetadata(cached)
	watcher.syncMetadataUpdate(previous, current)
	status = readPod().Body().Map().AsRaw()["status"].(map[string]any)
	require.NotContains(t, status, "podIP", "body replacement removes omitted fields")
	require.EqualValues(t, 3, status["containerStatuses"].([]any)[0].(map[string]any)["restartCount"])

	sink.Reset()
	watcher.config.EmitPodResourceBody = false
	watcher.syncMetadataUpdate(nil, watcher.objMetadata(original))
	require.Equal(t, "Empty", readPod().Body().Type().String())
	_, ok = readPod().Attributes().Get("suse.entity.body.profile")
	require.False(t, ok)

	sink.Reset()
	watcher.config.EmitPodResourceBody = true
	oversized := original.DeepCopy()
	oversized.Labels = map[string]string{"large": strings.Repeat("x", 65536)}
	watcher.syncMetadataUpdate(nil, watcher.objMetadata(oversized))
	require.Equal(t, "Empty", readPod().Body().Type().String(), "oversized body must not be emitted partially")
}
