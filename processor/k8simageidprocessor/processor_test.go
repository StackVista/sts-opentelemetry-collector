package k8simageidprocessor //nolint:testpackage // Drives refreshes and inspects the store.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

const (
	testNamespace = "shop"
	webUID        = "uid-web"
	webPod        = "web-0"
	appContainer  = "app"
	noImageID     = "<none>"
	newDigest     = "sha256:new"
	digest        = "sha256:4c1e997385b8fb4ad4d1d3c7e5af7ff3f882e8ea2ef8f1a3c6b5e1ad1c1e9c2a"
	forbidden     = `Forbidden (user=system:serviceaccount:obs:node-collector, verb=get, resource=nodes, subresource=proxy)`
)

// fakeKubelet serves its current body on /pods, or fails with its status
// while failures remain; a negative count fails every request.
type fakeKubelet struct {
	*httptest.Server
	mu       sync.Mutex
	body     []byte
	status   int
	failures int
}

func newFakeKubelet(t *testing.T, body []byte) *fakeKubelet {
	t.Helper()
	k := &fakeKubelet{body: body}
	k.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k.mu.Lock()
		defer k.mu.Unlock()
		switch {
		case r.URL.Path != "/pods":
			http.NotFound(w, r)
		case k.failures != 0:
			if k.failures > 0 {
				k.failures--
			}
			http.Error(w, forbidden, k.status)
		default:
			_, _ = w.Write(k.body)
		}
	}))
	t.Cleanup(k.Close)
	return k
}

func (k *fakeKubelet) serve(body []byte) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.body, k.failures = body, 0
}

func (k *fakeKubelet) fail(status, times int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.status, k.failures = status, times
}

func fixture(t *testing.T) []byte {
	t.Helper()
	body, err := os.ReadFile("testdata/pods.json")
	require.NoError(t, err)
	return body
}

// pods renders a kubelet /pods response; each pod is name, uid and
// container/imageID pairs.
func pods(t *testing.T, specs ...[]string) []byte {
	t.Helper()
	items := make([]any, 0, len(specs))
	for _, s := range specs {
		var statuses []any
		for i := 2; i+1 < len(s); i += 2 {
			statuses = append(statuses, map[string]any{
				"name": s[i], "image": "registry.example.com/shop/" + s[i] + ":1.0", "imageID": s[i+1],
				"ready": true, "state": map[string]any{"running": map[string]any{}},
			})
		}
		items = append(items, map[string]any{
			"metadata": map[string]any{"name": s[0], "namespace": testNamespace, "uid": s[1]},
			"spec":     map[string]any{"nodeName": "worker-1"},
			"status":   map[string]any{"phase": "Running", "containerStatuses": statuses},
		})
	}
	body, err := json.Marshal(map[string]any{"kind": "PodList", "apiVersion": "v1", "items": items})
	require.NoError(t, err)
	return body
}

func testConfig(k *fakeKubelet) *Config {
	cfg, _ := createDefaultConfig().(*Config)
	cfg.Endpoint = k.URL
	cfg.AuthType = kubelet.AuthTypeNone
	cfg.RefreshInterval = time.Hour
	cfg.WaitForMetadata = true
	return cfg
}

func startProcessor(t *testing.T, cfg *Config) (*imageIDProcessor, *observer.ObservedLogs) {
	t.Helper()
	core, logs := observer.New(zap.WarnLevel)
	p := newImageIDProcessor(cfg, kubelet.ServiceAccount{}, zap.New(core))
	// The tests read every refresh; the shared response cache has its own tests.
	p.maxAge = 0
	require.NoError(t, p.start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, p.shutdown(context.Background())) })
	return p, logs
}

func refresh(t *testing.T, p *imageIDProcessor) {
	t.Helper()
	require.NoError(t, p.refresh(context.Background()))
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
	p, _ := startProcessor(t, testConfig(newFakeKubelet(t, fixture(t))))
	assert.Equal(t, []string{
		"registry.example.com/shop/docker@" + digest,
		"registry.example.com/shop/containerd@" + digest,
		digest,
	}, imageIDs(t, p,
		resource{attrPodUID: "uid-docker", attrContainerName: "docker"},
		resource{attrPodUID: "uid-containerd", attrContainerName: "containerd"},
		resource{attrPodUID: "uid-local", attrContainerName: "local"},
	))
}

func TestImageIDMatching(t *testing.T) {
	p, _ := startProcessor(t, testConfig(newFakeKubelet(t, fixture(t))))
	for name, tc := range map[string]struct {
		resource resource
		want     string
	}{
		"by uid":                     {resource{attrPodUID: webUID, attrContainerName: appContainer}, digest},
		"by namespace and name":      {resource{attrNamespace: testNamespace, attrPodName: webPod, attrContainerName: appContainer}, digest},
		"uid wins over name":         {resource{attrPodUID: "uid-other", attrNamespace: testNamespace, attrPodName: webPod, attrContainerName: appContainer}, noImageID},
		"init container":             {resource{attrPodUID: webUID, attrContainerName: "init"}, "sha256:init"},
		"ephemeral container":        {resource{attrPodUID: webUID, attrContainerName: "debug"}, "sha256:debug"},
		"empty image ID":             {resource{attrPodUID: webUID, attrContainerName: "starting"}, noImageID},
		"no image ID":                {resource{attrPodUID: webUID, attrContainerName: "pending"}, noImageID},
		"unknown container":          {resource{attrPodUID: webUID, attrContainerName: "sidecar"}, noImageID},
		"pod-level resource":         {resource{attrPodUID: webUID}, noImageID},
		"name without namespace":     {resource{attrPodName: webPod, attrContainerName: appContainer}, noImageID},
		"unknown pod":                {resource{attrPodUID: "uid-gone", attrContainerName: appContainer}, noImageID},
		"node resource":              {resource{"k8s.node.name": "worker-1"}, noImageID},
		"existing value is kept":     {resource{attrPodUID: webUID, attrContainerName: appContainer, attrContainerImageID: "sha256:kept"}, "sha256:kept"},
		"empty container name":       {resource{attrPodUID: webUID, attrContainerName: ""}, noImageID},
		"existing empty value stays": {resource{attrPodUID: webUID, attrContainerName: appContainer, attrContainerImageID: ""}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, []string{tc.want}, imageIDs(t, p, tc.resource))
		})
	}
}

func TestImageIDFollowsPodChanges(t *testing.T) {
	k := newFakeKubelet(t, pods(t, []string{webPod, webUID, appContainer, ""}))
	cfg := testConfig(k)
	cfg.PodDeleteGracePeriod = time.Second
	p, _ := startProcessor(t, cfg)
	byName := resource{attrNamespace: testNamespace, attrPodName: webPod, attrContainerName: appContainer}
	byUID := resource{attrPodUID: webUID, attrContainerName: appContainer}
	assert.Equal(t, []string{noImageID}, imageIDs(t, p, byName))

	k.serve(pods(t, []string{webPod, webUID, appContainer, digest}))
	refresh(t, p)
	assert.Equal(t, []string{digest}, imageIDs(t, p, byName), "updated")

	k.serve(pods(t))
	refresh(t, p)
	assert.Equal(t, []string{digest}, imageIDs(t, p, byUID), "kept by uid during the delete grace period")
	assert.Equal(t, []string{noImageID}, imageIDs(t, p, byName), "not matched by name once deleted")

	k.serve(pods(t, []string{webPod, "uid-web-2", appContainer, newDigest}))
	refresh(t, p)
	assert.Equal(t, []string{newDigest}, imageIDs(t, p, byName), "the replacement takes the name")
	assert.Equal(t, []string{digest}, imageIDs(t, p, byUID), "the old Pod is still in its grace period")

	require.Eventually(t, func() bool { return imageIDs(t, p, byUID)[0] == noImageID }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, []string{newDigest}, imageIDs(t, p, byName), "the replacement keeps its name")
}

// A Pod recreated under the same name, as in a StatefulSet rolling update:
// between a refresh that sees the old Pod leave and one that sees its
// replacement, a name lookup finds nothing rather than the old image ID.
func TestRecreatedPodGetsNoImageIDFromItsPredecessor(t *testing.T) {
	k := newFakeKubelet(t, pods(t, []string{webPod, webUID, appContainer, digest}))
	p, _ := startProcessor(t, testConfig(k))
	byName := resource{attrNamespace: testNamespace, attrPodName: webPod, attrContainerName: appContainer}

	k.serve(pods(t))
	refresh(t, p)
	assert.Equal(t, []string{noImageID}, imageIDs(t, p, byName), "old Pod left")

	k.serve(pods(t, []string{webPod, "uid-web-2", appContainer, newDigest}))
	refresh(t, p)
	assert.Equal(t, []string{newDigest}, imageIDs(t, p, byName), "replacement seen")
}

func TestPodReturningDuringGracePeriodIsKept(t *testing.T) {
	k := newFakeKubelet(t, pods(t, []string{webPod, webUID, appContainer, digest}))
	cfg := testConfig(k)
	cfg.PodDeleteGracePeriod = 100 * time.Millisecond
	p, _ := startProcessor(t, cfg)
	byUID := resource{attrPodUID: webUID, attrContainerName: appContainer}

	k.serve(pods(t))
	refresh(t, p)
	k.serve(pods(t, []string{webPod, webUID, appContainer, digest}))
	refresh(t, p)
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, []string{digest}, imageIDs(t, p, byUID))
}

func TestDeleteWithoutGracePeriod(t *testing.T) {
	k := newFakeKubelet(t, pods(t, []string{webPod, webUID, appContainer, digest}))
	cfg := testConfig(k)
	cfg.PodDeleteGracePeriod = 0
	p, _ := startProcessor(t, cfg)
	byUID := resource{attrPodUID: webUID, attrContainerName: appContainer}
	assert.Equal(t, []string{digest}, imageIDs(t, p, byUID))
	k.serve(pods(t))
	refresh(t, p)
	assert.Equal(t, []string{noImageID}, imageIDs(t, p, byUID))
}

func TestFailedFetchKeepsPodsAndLogs(t *testing.T) {
	k := newFakeKubelet(t, pods(t, []string{webPod, webUID, appContainer, digest}))
	cfg := testConfig(k)
	cfg.PodDeleteGracePeriod = 0
	p, logs := startProcessor(t, cfg)
	byUID := resource{attrPodUID: webUID, attrContainerName: appContainer}

	k.fail(http.StatusForbidden, -1)
	require.ErrorContains(t, p.refresh(context.Background()), "nodes/proxy")
	assert.Equal(t, []string{digest}, imageIDs(t, p, byUID), "an outage does not delete Pods")
	require.Equal(t, 1, logs.Len())
	entry := logs.All()[0]
	assert.Equal(t, zap.WarnLevel, entry.Level)
	assert.Contains(t, entry.ContextMap()["error"], "403 Forbidden")

	k.serve([]byte(`not json`))
	require.ErrorContains(t, p.refresh(context.Background()), "decode")
	assert.Equal(t, []string{digest}, imageIDs(t, p, byUID))
}

func TestStartTimesOutWaitingForMetadata(t *testing.T) {
	k := newFakeKubelet(t, nil)
	k.fail(http.StatusForbidden, -1)
	cfg := testConfig(k)
	cfg.WaitForMetadataTimeout = 100 * time.Millisecond
	core, logs := observer.New(zap.WarnLevel)
	p := newImageIDProcessor(cfg, kubelet.ServiceAccount{}, zap.New(core))
	t.Cleanup(func() { require.NoError(t, p.shutdown(context.Background())) })
	err := p.start(context.Background(), componenttest.NewNopHost())
	require.ErrorContains(t, err, "timed out")
	require.ErrorContains(t, err, "nodes/proxy")
	assert.Positive(t, logs.FilterMessageSnippet("kubelet Pod list").Len())
}

func TestStartRetriesUntilTheFirstFetch(t *testing.T) {
	k := newFakeKubelet(t, pods(t, []string{webPod, webUID, appContainer, digest}))
	k.fail(http.StatusServiceUnavailable, 1)
	cfg := testConfig(k)
	cfg.WaitForMetadataTimeout = 5 * time.Second
	p, logs := startProcessor(t, cfg)
	assert.Equal(t, 1, logs.Len())
	assert.Equal(t, []string{digest}, imageIDs(t, p, resource{attrPodUID: webUID, attrContainerName: appContainer}))
}

func TestStartRetriesPastAMalformedPodList(t *testing.T) {
	good := pods(t, []string{webPod, webUID, appContainer, digest})
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			_, _ = w.Write([]byte(`{"items": [`))
			return
		}
		_, _ = w.Write(good)
	}))
	t.Cleanup(srv.Close)
	cfg, _ := createDefaultConfig().(*Config)
	cfg.Endpoint = srv.URL
	cfg.AuthType = kubelet.AuthTypeNone
	cfg.RefreshInterval = 30 * time.Second
	cfg.WaitForMetadata = true
	p := newImageIDProcessor(cfg, kubelet.ServiceAccount{}, zap.NewNop())
	require.Greater(t, p.maxAge, cfg.WaitForMetadataTimeout, "the cached response would outlive the wait")
	require.NoError(t, p.start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, p.shutdown(context.Background())) })
	assert.Equal(t, int64(2), requests.Load())
	assert.Equal(t, []string{digest}, imageIDs(t, p, resource{attrPodUID: webUID, attrContainerName: appContainer}))
}

func TestStartWithoutWaitingPollsInTheBackground(t *testing.T) {
	k := newFakeKubelet(t, nil)
	k.fail(http.StatusServiceUnavailable, -1)
	cfg := testConfig(k)
	cfg.WaitForMetadata = false
	cfg.RefreshInterval = 10 * time.Millisecond
	p, _ := startProcessor(t, cfg)
	byUID := resource{attrPodUID: webUID, attrContainerName: appContainer}
	assert.Equal(t, []string{noImageID}, imageIDs(t, p, byUID))

	k.serve(pods(t, []string{webPod, webUID, appContainer, digest}))
	require.Eventually(t, func() bool { return imageIDs(t, p, byUID)[0] == digest }, 5*time.Second, 10*time.Millisecond)
	k.serve(pods(t, []string{webPod, webUID, appContainer, newDigest}))
	require.Eventually(t, func() bool { return imageIDs(t, p, byUID)[0] == newDigest }, 5*time.Second, 10*time.Millisecond)
}
