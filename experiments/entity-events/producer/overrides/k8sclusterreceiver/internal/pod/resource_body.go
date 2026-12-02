// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package pod

import (
	"encoding/json"
	"fmt"

	metadataPkg "github.com/open-telemetry/opentelemetry-collector-contrib/pkg/experimentalmetricmetadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver/internal/metadata"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const resourceBodyProfile = "k8s.pod.resource.v1"
const maxResourceBodyBytes = 64 * 1024

// TransformResource keeps only the configuration/status supported by this profile.
func TransformResource(source *corev1.Pod) *corev1.Pod {
	target := Transform(source)
	target.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}
	target.Spec.RestartPolicy = source.Spec.RestartPolicy
	target.Spec.ServiceAccountName = source.Spec.ServiceAccountName
	target.Spec.SchedulerName = source.Spec.SchedulerName
	target.Spec.DNSPolicy = source.Spec.DNSPolicy
	target.Spec.HostNetwork = source.Spec.HostNetwork
	target.Spec.PriorityClassName = source.Spec.PriorityClassName
	target.Spec.Containers = resourceContainers(source.Spec.Containers)
	target.Spec.InitContainers = resourceContainers(source.Spec.InitContainers)
	target.Status.PodIP = source.Status.PodIP
	target.Status.HostIP = source.Status.HostIP
	target.Status.StartTime = source.Status.StartTime.DeepCopy()
	target.Status.Conditions = nil
	for _, condition := range source.Status.Conditions {
		target.Status.Conditions = append(target.Status.Conditions, corev1.PodCondition{
			Type: condition.Type, Status: condition.Status, Reason: condition.Reason,
			LastProbeTime: condition.LastProbeTime, LastTransitionTime: condition.LastTransitionTime,
		})
	}
	target.Status.ContainerStatuses = resourceContainerStatuses(source.Status.ContainerStatuses)
	target.Status.InitContainerStatuses = resourceContainerStatuses(source.Status.InitContainerStatuses)
	return target
}

func resourceContainers(containers []corev1.Container) []corev1.Container {
	var out []corev1.Container
	for _, c := range containers {
		out = append(out, corev1.Container{
			Name: c.Name, Image: c.Image, ImagePullPolicy: c.ImagePullPolicy,
			Ports: append([]corev1.ContainerPort(nil), c.Ports...), Resources: *c.Resources.DeepCopy(),
		})
	}
	return out
}

func resourceContainerStatuses(statuses []corev1.ContainerStatus) []corev1.ContainerStatus {
	var out []corev1.ContainerStatus
	for _, s := range statuses {
		out = append(out, corev1.ContainerStatus{
			Name: s.Name, Image: s.Image, ImageID: s.ImageID, ContainerID: s.ContainerID,
			Ready: s.Ready, RestartCount: s.RestartCount, Started: s.Started,
			State: resourceContainerState(s.State), LastTerminationState: resourceContainerState(s.LastTerminationState),
		})
	}
	return out
}

func resourceContainerState(state corev1.ContainerState) corev1.ContainerState {
	out := *state.DeepCopy()
	if out.Waiting != nil {
		out.Waiting.Message = ""
	}
	if out.Terminated != nil {
		out.Terminated.Message = ""
	}
	return out
}

// PopulateResourceBody serializes the sanitized cache object, never the raw API object.
func PopulateResourceBody(pod *corev1.Pod, entities map[metadataPkg.ResourceID]*metadata.KubernetesMetadata, logger *zap.Logger) {
	entity := entities[metadataPkg.ResourceID(pod.UID)]
	if entity == nil {
		return
	}
	body, err := resourceBody(TransformResource(pod))
	if err != nil {
		logger.Warn("Pod resource body omitted", zap.String("reason", err.Error()))
		return
	}
	entity.ResourceBody = body
	entity.BodyProfile = resourceBodyProfile
}

func resourceBody(pod *corev1.Pod) (*pcommon.Map, error) {
	payload, err := json.Marshal(pod)
	if err != nil {
		return nil, fmt.Errorf("serialize: %w", err)
	}
	if len(payload) > maxResourceBodyBytes {
		return nil, fmt.Errorf("resource exceeds %d bytes", maxResourceBodyBytes)
	}
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	body := pcommon.NewMap()
	if err := body.FromRaw(decoded); err != nil {
		return nil, fmt.Errorf("convert: %w", err)
	}
	return &body, nil
}
