package kubeletpodspecreceiver

import (
	"slices"
	"strings"

	"github.com/distribution/reference"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ddkubernetes "github.com/stackvista/sts-opentelemetry-collector/receiver/kubeletpodspecreceiver/internal/ddcompat/kubernetes"
)

// Resource attributes, named as kubeletstats and k8sattributes name them.
const (
	attrNamespace     = "k8s.namespace.name"
	attrNode          = "k8s.node.name"
	attrPodName       = "k8s.pod.name"
	attrPodUID        = "k8s.pod.uid"
	attrContainerName = "k8s.container.name"
	attrContainerID   = "container.id"
	attrImageName     = "container.image.name"
	attrImageTag      = "container.image.tag"
	attrImageID       = "container.image.id"
	attrDeployment    = "k8s.deployment.name"
	attrReplicaSet    = "k8s.replicaset.name"
	attrDaemonSet     = "k8s.daemonset.name"
	attrStatefulSet   = "k8s.statefulset.name"
	attrJob           = "k8s.job.name"
	attrCronJob       = "k8s.cronjob.name"
	// Agent V2 tags with no semantic convention keep their Agent V2 name.
	attrPVC = "persistentvolumeclaim"
)

const dockerImageIDPrefix = "docker-pullable://"

// cardinality is the Agent V2 tagger cardinality a series is tagged with.
type cardinality int

const (
	lowCardinality cardinality = iota
	orchestratorCardinality
	highCardinality
)

type attribute struct {
	key, value string
}

// attributes is an ordered attribute set; setting a key again replaces it.
type attributes []attribute

func (a *attributes) set(key, value string) {
	if value == "" {
		return
	}
	for i := range *a {
		if (*a)[i].key == key {
			(*a)[i].value = value
			return
		}
	}
	*a = append(*a, attribute{key, value})
}

// identity is independent of insertion order, which follows OwnerReferences.
func (a attributes) identity() string {
	sorted := slices.Clone(a)
	slices.SortFunc(sorted, func(x, y attribute) int { return strings.Compare(x.key, y.key) })
	var b strings.Builder
	for _, kv := range sorted {
		b.WriteString(kv.key)
		b.WriteByte(0)
		b.WriteString(kv.value)
		b.WriteByte(0)
	}
	return b.String()
}

// podAttributes is the pod's Agent V2 tagger tag set at c, as far as /pods
// carries it.
func podAttributes(pod *corev1.Pod, c cardinality) attributes {
	var a attributes
	a.set(attrNamespace, pod.Namespace)
	if c >= orchestratorCardinality {
		a.set(attrPodName, pod.Name)
		a.set(attrPodUID, string(pod.UID))
	}
	a.set(attrNode, pod.Spec.NodeName)
	for _, owner := range pod.OwnerReferences {
		ownerAttributes(&a, pod, owner, c)
	}
	for _, l := range [...]struct{ label, attr string }{
		{"app.kubernetes.io/name", "kube_app_name"},
		{"app.kubernetes.io/instance", "kube_app_instance"},
		{"app.kubernetes.io/version", "kube_app_version"},
		{"app.kubernetes.io/component", "kube_app_component"},
		{"app.kubernetes.io/part-of", "kube_app_part_of"},
		{"app.kubernetes.io/managed-by", "kube_app_managed_by"},
	} {
		a.set(l.attr, pod.Labels[l.label])
	}
	return a
}

// ownerAttributes follows the tagger's extractTagsFromPodOwner.
func ownerAttributes(a *attributes, pod *corev1.Pod, owner metav1.OwnerReference, c cardinality) {
	switch owner.Kind {
	case "Deployment":
		a.set(attrDeployment, owner.Name)
	case "DaemonSet":
		a.set(attrDaemonSet, owner.Name)
	case "StatefulSet":
		a.set(attrStatefulSet, owner.Name)
		a.set(attrPVC, lastClaimName(pod))
	case "Job":
		if cronJob, _ := ddkubernetes.ParseCronJobForJob(owner.Name); cronJob != "" {
			// A CronJob's Job is an orchestrator-cardinality tag.
			if c >= orchestratorCardinality {
				a.set(attrJob, owner.Name)
			}
			a.set(attrCronJob, cronJob)
		} else {
			a.set(attrJob, owner.Name)
		}
	case "ReplicaSet":
		a.set(attrDeployment, ddkubernetes.ParseDeploymentForReplicaSet(owner.Name))
		a.set(attrReplicaSet, owner.Name)
	}
}

// lastClaimName is the persistentvolumeclaim tag value the Receiver stores: the
// tagger tags every claim and the last of the sorted values wins.
func lastClaimName(pod *corev1.Pod) string {
	var claims []string
	for _, v := range pod.Spec.Volumes {
		if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName != "" {
			claims = append(claims, v.PersistentVolumeClaim.ClaimName)
		}
	}
	if len(claims) == 0 {
		return ""
	}
	return slices.Max(claims)
}

// containerAttributes adds the container's tags at c to the pod's. id is only
// used at high cardinality.
func containerAttributes(
	pod *corev1.Pod, status *corev1.ContainerStatus, spec *corev1.Container, id string, c cardinality,
) attributes {
	a := podAttributes(pod, c)
	a.set(attrContainerName, status.Name)
	if c == highCardinality {
		a.set(attrContainerID, id)
	}
	image := status.Image
	if spec != nil {
		image = spec.Image
	}
	if ref, err := reference.Parse(image); err == nil {
		if named, ok := ref.(reference.Named); ok {
			a.set(attrImageName, named.Name())
			tag := "latest"
			if tagged, ok := named.(reference.Tagged); ok {
				tag = tagged.Tag()
			}
			a.set(attrImageTag, tag)
		}
	}
	// Agent V2's image_id: the kubelet's imageID in any format, without Docker's prefix.
	a.set(attrImageID, strings.TrimPrefix(status.ImageID, dockerImageIDPrefix))
	return a
}
