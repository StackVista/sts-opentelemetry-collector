package kubeletpodspecreceiver

import (
	"maps"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pmetric"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// A port of Agent V2's kubelet check pod provider
// (pkg/collector/corechecks/containers/kubelet/provider/pod/provider.go), fed
// as the agent feeds it: from /pods through workloadmeta, which drops pods
// without a UID, container statuses without a container ID and, by default,
// ephemeral containers.

const metricPrefix = "kubernetes."

// reportedReason is the provider's includeContainerStateReason.
func reportedReason(state, reason string) bool {
	switch state {
	case "waiting":
		switch reason {
		case "errimagepull", "imagepullbackoff", "crashloopbackoff", "containercreating",
			"createcontainererror", "invalidimagename", "createcontainerconfigerror":
			return true
		}
	case "terminated":
		switch reason {
		case "oomkilled", "containercannotrun", "error":
			return true
		}
	}
	return false
}

func podMetrics(items []corev1.Pod, now time.Time, expiration time.Duration) pmetric.Metrics {
	b := newSeriesBuilder(now)
	pods, expired := unexpiredPods(items, now, expiration)
	b.gauge(nil, metricPrefix+"pods.expired", float64(expired), "")

	running := newRunningAggregator()
	for _, pod := range pods {
		if pod.UID == "" {
			continue
		}
		processPod(b, running, pod, now)
	}
	running.emit(b)
	return b.metrics()
}

// unexpiredPods is the agent's pod list filter (kubelet/json.go): pods that are
// neither running nor pending are dropped once every container finished
// before the cutoff, which includes such pods without container statuses.
func unexpiredPods(items []corev1.Pod, now time.Time, expiration time.Duration) ([]*corev1.Pod, int) {
	pods := make([]*corev1.Pod, 0, len(items))
	cutoff := now.Add(-expiration)
	expired := 0
	for i := range items {
		pod := &items[i]
		if expiration <= 0 || pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodPending {
			pods = append(pods, pod)
			continue
		}
		isExpired := true
		for _, c := range pod.Status.ContainerStatuses {
			t := c.State.Terminated
			if t == nil || t.FinishedAt.IsZero() || t.FinishedAt.After(cutoff) {
				isExpired = false
				break
			}
		}
		if isExpired {
			expired++
			continue
		}
		pods = append(pods, pod)
	}
	return pods, expired
}

func processPod(b *seriesBuilder, running *runningAggregator, pod *corev1.Pod, now time.Time) {
	statuses := slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses)
	specs := slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers)
	for i := range statuses {
		status := &statuses[i]
		id, ok := containerID(status.ContainerID)
		if !ok {
			continue
		}
		var spec *corev1.Container
		if j := slices.IndexFunc(specs, func(c corev1.Container) bool { return c.Name == status.Name }); j >= 0 {
			spec = &specs[j]
		}
		running.recordContainer(pod, status, spec)
		if spec == nil {
			continue
		}
		containerSpecMetrics(b, pod, status, spec, id)
		containerStatusMetrics(b, pod, status, spec)
	}
	podTerminationMetric(b, pod, now)
	podResizeMetric(b, pod)
	running.recordPod(pod)
}

// containerID is the ID after the runtime prefix, as KubeContainerIDToTaggerEntityID
// parses it.
func containerID(kubeID string) (string, bool) {
	sep := strings.LastIndex(kubeID, "://")
	if sep == -1 || len(kubeID) <= sep+len("://") {
		return "", false
	}
	return kubeID[sep+len("://"):], true
}

// The tagger has no kube_namespace tag for a pod without a namespace, and the
// provider skips container series without one.
func hasNamespace(pod *corev1.Pod) bool {
	return pod.Namespace != ""
}

func containerSpecMetrics(
	b *seriesBuilder, pod *corev1.Pod, status *corev1.ContainerStatus, spec *corev1.Container, id string,
) {
	if pod.Status.Phase != corev1.PodRunning && pod.Status.Phase != corev1.PodPending {
		return
	}
	if status.State.Terminated != nil && status.State.Terminated.Reason == "Completed" {
		return
	}
	if !hasNamespace(pod) {
		return
	}
	attrs := containerAttributes(pod, status, spec, id, highCardinality)
	for _, kind := range []struct {
		suffix string
		list   corev1.ResourceList
	}{{".requests", spec.Resources.Requests}, {".limits", spec.Resources.Limits}} {
		for _, name := range slices.Sorted(maps.Keys(kind.list)) {
			quantity := kind.list[name]
			b.gauge(attrs, metricPrefix+string(name)+kind.suffix, quantity.AsApproximateFloat64(), "")
		}
	}
}

func containerStatusMetrics(b *seriesBuilder, pod *corev1.Pod, status *corev1.ContainerStatus, spec *corev1.Container) {
	if pod.Name == "" || !hasNamespace(pod) {
		return
	}
	attrs := containerAttributes(pod, status, spec, "", orchestratorCardinality)
	b.gauge(attrs, metricPrefix+"containers.restarts", float64(status.RestartCount), "")
	stateMetrics(b, attrs, "state", status.State)
	stateMetrics(b, attrs, "last_state", status.LastTerminationState)
}

func stateMetrics(b *seriesBuilder, attrs attributes, key string, state corev1.ContainerState) {
	if state.Terminated != nil {
		if reason := strings.ToLower(state.Terminated.Reason); reportedReason("terminated", reason) {
			b.gauge(attrs, metricPrefix+"containers."+key+".terminated", 1, reason)
		}
	}
	if state.Waiting != nil {
		if reason := strings.ToLower(state.Waiting.Reason); reportedReason("waiting", reason) {
			b.gauge(attrs, metricPrefix+"containers."+key+".waiting", 1, reason)
		}
	}
}

func podTerminationMetric(b *seriesBuilder, pod *corev1.Pod, now time.Time) {
	if pod.DeletionTimestamp == nil {
		return
	}
	dur := now.Sub(pod.DeletionTimestamp.Time)
	if dur < 0 {
		return
	}
	b.gauge(podAttributes(pod, lowCardinality), metricPrefix+"pod.terminating.duration", dur.Seconds(), "")
}

func podResizeMetric(b *seriesBuilder, pod *corev1.Pod) {
	i := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == "PodResizePending"
	})
	if i < 0 {
		return
	}
	b.gauge(podAttributes(pod, highCardinality), metricPrefix+"pod.resize.pending", 1,
		strings.ToLower(pod.Status.Conditions[i].Reason))
}

// runningAggregator counts running containers and pods per low-cardinality
// tag set.
type runningAggregator struct {
	podHasRunningContainers map[types.UID]bool
	containers, pods        *counter
}

func newRunningAggregator() *runningAggregator {
	return &runningAggregator{podHasRunningContainers: map[types.UID]bool{}, containers: newCounter(), pods: newCounter()}
}

func (r *runningAggregator) recordContainer(pod *corev1.Pod, status *corev1.ContainerStatus, spec *corev1.Container) {
	if status.State.Running == nil || status.State.Running.StartedAt.IsZero() {
		return
	}
	r.podHasRunningContainers[pod.UID] = true
	if !hasNamespace(pod) {
		return
	}
	r.containers.add(containerAttributes(pod, status, spec, "", lowCardinality))
}

func (r *runningAggregator) recordPod(pod *corev1.Pod) {
	if r.podHasRunningContainers[pod.UID] {
		r.pods.add(podAttributes(pod, lowCardinality))
	}
}

func (r *runningAggregator) emit(b *seriesBuilder) {
	r.containers.emit(b, metricPrefix+"containers.running")
	r.pods.emit(b, metricPrefix+"pods.running")
}

type counter struct {
	byKey   map[string]int
	entries []counterEntry
}

type counterEntry struct {
	attrs attributes
	count float64
}

func newCounter() *counter {
	return &counter{byKey: map[string]int{}}
}

func (c *counter) add(attrs attributes) {
	key := attrs.identity()
	if i, ok := c.byKey[key]; ok {
		c.entries[i].count++
		return
	}
	c.byKey[key] = len(c.entries)
	c.entries = append(c.entries, counterEntry{attrs, 1})
}

func (c *counter) emit(b *seriesBuilder, name string) {
	for _, e := range c.entries {
		b.gauge(e.attrs, name, e.count, "")
	}
}
