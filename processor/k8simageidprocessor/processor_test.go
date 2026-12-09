package k8simageidprocessor //nolint:testpackage // Injects the fake clientset.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/pdata/pmetric"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const (
	testNode      = "node-a"
	testNamespace = "shop"
	webUID        = "uid-web"
	webPod        = "web-0"
	appContainer  = "app"
	noImageID     = "<none>"
	digest        = "sha256:4c1e997385b8fb4ad4d1d3c7e5af7ff3f882e8ea2ef8f1a3c6b5e1ad1c1e9c2a"
)

func pod(name, uid string, statuses ...corev1.ContainerStatus) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, UID: types.UID(uid)},
		Spec:       corev1.PodSpec{NodeName: testNode},
		Status:     corev1.PodStatus{ContainerStatuses: statuses},
	}
}

func status(name, imageID string) corev1.ContainerStatus {
	return corev1.ContainerStatus{Name: name, Image: "registry.example.com/shop/" + name + ":1.0", ImageID: imageID}
}

func startProcessor(t *testing.T, grace time.Duration, objects ...*corev1.Pod) (*imageIDProcessor, *fake.Clientset) {
	t.Helper()
	client := fake.NewClientset()
	for _, o := range objects {
		require.NoError(t, client.Tracker().Add(o))
	}
	cfg, _ := createDefaultConfig().(*Config)
	cfg.NodeName = testNode
	cfg.WaitForMetadata = true
	cfg.PodDeleteGracePeriod = grace
	p := newImageIDProcessor(cfg, func(*Config) (kubernetes.Interface, error) { return client, nil })
	require.NoError(t, p.start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, p.shutdown(context.Background())) })
	return p, client
}

type resource map[string]string

func metricsFor(resources ...resource) pmetric.Metrics {
	md := pmetric.NewMetrics()
	for _, r := range resources {
		rm := md.ResourceMetrics().AppendEmpty()
		for k, v := range r {
			rm.Resource().Attributes().PutStr(k, v)
		}
		m := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
		m.SetName("container.cpu.usage")
		m.SetEmptyGauge().DataPoints().AppendEmpty().SetDoubleValue(1)
	}
	return md
}

func imageIDs(t *testing.T, p *imageIDProcessor, resources ...resource) []string {
	t.Helper()
	md, err := p.processMetrics(context.Background(), metricsFor(resources...))
	require.NoError(t, err)
	out := make([]string, 0, md.ResourceMetrics().Len())
	for i := range md.ResourceMetrics().Len() {
		v, ok := md.ResourceMetrics().At(i).Resource().Attributes().Get(attrContainerImageID)
		if !ok {
			out = append(out, noImageID)
			continue
		}
		out = append(out, v.Str())
	}
	return out
}

func TestImageIDFromContainerStatus(t *testing.T) {
	p, _ := startProcessor(t, 0,
		pod(webPod, webUID, status("docker", "docker-pullable://registry.example.com/shop/docker@"+digest)),
		pod("api-0", "uid-api", status("containerd", "registry.example.com/shop/containerd@"+digest)),
		pod("kind-0", "uid-kind", status("local", digest)),
	)
	assert.Equal(t, []string{
		"registry.example.com/shop/docker@" + digest,
		"registry.example.com/shop/containerd@" + digest,
		digest,
	}, imageIDs(t, p,
		resource{attrPodUID: webUID, attrContainerName: "docker"},
		resource{attrPodUID: "uid-api", attrContainerName: "containerd"},
		resource{attrPodUID: "uid-kind", attrContainerName: "local"},
	))
}

func TestImageIDMatching(t *testing.T) {
	p, _ := startProcessor(t, 0, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: webPod, Namespace: testNamespace, UID: webUID},
		Spec:       corev1.PodSpec{NodeName: testNode},
		Status: corev1.PodStatus{
			InitContainerStatuses:      []corev1.ContainerStatus{status("init", "sha256:init")},
			ContainerStatuses:          []corev1.ContainerStatus{status(appContainer, digest), status("starting", "")},
			EphemeralContainerStatuses: []corev1.ContainerStatus{status("debug", "sha256:debug")},
		},
	})
	for name, tc := range map[string]struct {
		resource resource
		want     string
	}{
		"by uid":                     {resource{attrPodUID: webUID, attrContainerName: appContainer}, digest},
		"by namespace and name":      {resource{attrNamespace: testNamespace, attrPodName: webPod, attrContainerName: appContainer}, digest},
		"uid wins over name":         {resource{attrPodUID: "uid-other", attrNamespace: testNamespace, attrPodName: webPod, attrContainerName: appContainer}, noImageID},
		"init container":             {resource{attrPodUID: webUID, attrContainerName: "init"}, "sha256:init"},
		"ephemeral container":        {resource{attrPodUID: webUID, attrContainerName: "debug"}, "sha256:debug"},
		"container without image ID": {resource{attrPodUID: webUID, attrContainerName: "starting"}, noImageID},
		"unknown container":          {resource{attrPodUID: webUID, attrContainerName: "sidecar"}, noImageID},
		"pod-level resource":         {resource{attrPodUID: webUID}, noImageID},
		"name without namespace":     {resource{attrPodName: webPod, attrContainerName: appContainer}, noImageID},
		"unknown pod":                {resource{attrPodUID: "uid-gone", attrContainerName: appContainer}, noImageID},
		"node resource":              {resource{"k8s.node.name": testNode}, noImageID},
		"existing value is kept":     {resource{attrPodUID: webUID, attrContainerName: appContainer, attrContainerImageID: "sha256:kept"}, "sha256:kept"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, []string{tc.want}, imageIDs(t, p, tc.resource))
		})
	}
}

func TestWatchIsLimitedToTheNode(t *testing.T) {
	_, client := startProcessor(t, 0)
	var selectors []string
	for _, a := range client.Actions() {
		if l, ok := a.(k8stesting.ListAction); ok && a.GetResource().Resource == "pods" {
			selectors = append(selectors, l.GetListRestrictions().Fields.String())
		}
	}
	require.NotEmpty(t, selectors)
	for _, s := range selectors {
		assert.Equal(t, "spec.nodeName="+testNode, s)
	}
}

func TestImageIDFollowsPodChanges(t *testing.T) {
	p, client := startProcessor(t, time.Second, pod(webPod, webUID, status(appContainer, "")))
	byName := resource{attrNamespace: testNamespace, attrPodName: webPod, attrContainerName: appContainer}
	assert.Equal(t, []string{noImageID}, imageIDs(t, p, byName))

	ctx := context.Background()
	_, err := client.CoreV1().Pods(testNamespace).Update(ctx, pod(webPod, webUID, status(appContainer, digest)), metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return imageIDs(t, p, byName)[0] == digest }, 5*time.Second, 10*time.Millisecond)

	require.NoError(t, client.CoreV1().Pods(testNamespace).Delete(ctx, webPod, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		p.pods.mu.RLock()
		defer p.pods.mu.RUnlock()
		return p.pods.byUID[webUID] != nil && p.pods.byUID[webUID].deleted
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, []string{digest}, imageIDs(t, p, byName), "kept during the delete grace period")

	_, err = client.CoreV1().Pods(testNamespace).Create(ctx, pod(webPod, "uid-web-2", status(appContainer, "sha256:new")), metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return imageIDs(t, p, byName)[0] == "sha256:new" }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, []string{digest}, imageIDs(t, p, resource{attrPodUID: webUID, attrContainerName: appContainer}))

	require.Eventually(t, func() bool {
		return imageIDs(t, p, resource{attrPodUID: webUID, attrContainerName: appContainer})[0] == noImageID
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, []string{"sha256:new"}, imageIDs(t, p, byName), "the replacement keeps its name")
}

func TestDeleteWithoutGracePeriod(t *testing.T) {
	p, client := startProcessor(t, 0, pod(webPod, webUID, status(appContainer, digest)))
	byUID := resource{attrPodUID: webUID, attrContainerName: appContainer}
	assert.Equal(t, []string{digest}, imageIDs(t, p, byUID))
	require.NoError(t, client.CoreV1().Pods(testNamespace).Delete(context.Background(), webPod, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool { return imageIDs(t, p, byUID)[0] == noImageID }, 5*time.Second, 10*time.Millisecond)
}

func TestTrimPod(t *testing.T) {
	full := pod(webPod, webUID, status(appContainer, digest))
	full.ResourceVersion = "42"
	full.Labels = map[string]string{appContainer: "web"}
	full.Spec.Containers = []corev1.Container{{Name: appContainer, Image: "web:1.0"}}
	got, err := trimPod(full)
	require.NoError(t, err)
	assert.Equal(t, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: webPod, Namespace: testNamespace, UID: webUID, ResourceVersion: "42"},
		Status: corev1.PodStatus{
			ContainerStatuses:          []corev1.ContainerStatus{{Name: appContainer, ImageID: digest}},
			InitContainerStatuses:      []corev1.ContainerStatus{},
			EphemeralContainerStatuses: []corev1.ContainerStatus{},
		},
	}, got)
	other := "not a pod"
	got, err = trimPod(other)
	require.NoError(t, err)
	assert.Equal(t, other, got)
}
