package kubelet_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

const testTimeout = 5 * time.Second

// countingKubelet answers /pods with the request number, failing while
// failures remain and holding each request until gate is closed.
type countingKubelet struct {
	*httptest.Server
	requests atomic.Int64
	failures atomic.Int64
	gate     chan struct{}
}

func newCountingKubelet(t *testing.T, held bool) *countingKubelet {
	t.Helper()
	k := &countingKubelet{gate: make(chan struct{})}
	if !held {
		close(k.gate)
	}
	k.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := k.requests.Add(1)
		select {
		case <-k.gate:
		case <-r.Context().Done():
			return
		}
		if k.failures.Add(-1) >= 0 {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprintf(w, `{"request":%d}`, n)
	}))
	t.Cleanup(k.Close)
	return k
}

func acquire(t *testing.T, endpoint string, timeout time.Duration) *kubelet.SharedClient {
	t.Helper()
	cfg := clientConfig(endpoint)
	cfg.AuthType = kubelet.AuthTypeNone
	c, err := kubelet.AcquireShared(cfg, kubelet.ServiceAccount{}, timeout)
	require.NoError(t, err)
	t.Cleanup(c.Release)
	return c
}

func get(t *testing.T, c *kubelet.SharedClient, maxAge time.Duration) string {
	t.Helper()
	body, err := c.Get(context.Background(), kubelet.PodsPath, maxAge)
	require.NoError(t, err)
	return string(body)
}

func TestSharedConcurrentCallersShareOneRequest(t *testing.T) {
	k := newCountingKubelet(t, true)
	a, b := acquire(t, k.URL, testTimeout), acquire(t, k.URL, testTimeout)

	var wg sync.WaitGroup
	bodies := make([][]byte, 20)
	errs := make([]error, len(bodies))
	for i := range bodies {
		c := a
		if i%2 == 1 {
			c = b
		}
		wg.Go(func() { bodies[i], errs[i] = c.Get(context.Background(), kubelet.PodsPath, time.Hour) })
	}
	require.Eventually(t, func() bool { return k.requests.Load() == 1 }, testTimeout, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	close(k.gate)
	wg.Wait()

	assert.Equal(t, int64(1), k.requests.Load())
	for i, body := range bodies {
		require.NoError(t, errs[i])
		assert.JSONEq(t, `{"request":1}`, string(body))
	}
}

func TestSharedResponseExpires(t *testing.T) {
	k := newCountingKubelet(t, false)
	c := acquire(t, k.URL, testTimeout)
	maxAge := 100 * time.Millisecond

	assert.JSONEq(t, `{"request":1}`, get(t, c, maxAge))
	assert.JSONEq(t, `{"request":1}`, get(t, c, maxAge))
	time.Sleep(maxAge + 20*time.Millisecond)
	assert.JSONEq(t, `{"request":2}`, get(t, c, maxAge))
	assert.JSONEq(t, `{"request":3}`, get(t, c, 0), "a zero max age always reads")
}

func TestSharedErrorsAreNotCached(t *testing.T) {
	k := newCountingKubelet(t, false)
	k.failures.Store(1)
	c := acquire(t, k.URL, testTimeout)

	_, err := c.Get(context.Background(), kubelet.PodsPath, time.Hour)
	require.ErrorContains(t, err, "503 Service Unavailable")
	assert.JSONEq(t, `{"request":2}`, get(t, c, time.Hour))

	k.failures.Store(1)
	assert.JSONEq(t, `{"request":2}`, get(t, c, time.Hour), "a cached response is still served")
	_, err = c.Get(context.Background(), kubelet.PodsPath, 0)
	require.ErrorContains(t, err, "503")
	assert.JSONEq(t, `{"request":2}`, get(t, c, time.Hour), "a failure keeps the last response")
}

func TestSharedRequestOutlivesItsCaller(t *testing.T) {
	k := newCountingKubelet(t, true)
	c := acquire(t, k.URL, testTimeout)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := c.Get(ctx, kubelet.PodsPath, time.Hour)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	done := make(chan []byte)
	go func() {
		body, _ := c.Get(context.Background(), kubelet.PodsPath, time.Hour)
		done <- body
	}()
	close(k.gate)
	assert.JSONEq(t, `{"request":1}`, string(<-done), "the second caller joins the first request")
	assert.Equal(t, int64(1), k.requests.Load())
}

func TestSharedRequestTimeout(t *testing.T) {
	k := newCountingKubelet(t, true)
	t.Cleanup(func() { close(k.gate) })
	c := acquire(t, k.URL, 20*time.Millisecond)
	_, err := c.Get(context.Background(), kubelet.PodsPath, time.Hour)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestSharedKeySeparatesConnections(t *testing.T) {
	k, other := newCountingKubelet(t, false), newCountingKubelet(t, false)
	before := kubelet.SharedEntries()

	base := acquire(t, k.URL, testTimeout)
	same := acquire(t, k.URL, testTimeout)
	assert.Equal(t, before+1, kubelet.SharedEntries())
	get(t, base, time.Hour)
	get(t, same, time.Hour)
	assert.Equal(t, int64(1), k.requests.Load(), "the same connection shares")

	insecure := clientConfig(k.URL)
	insecure.AuthType = kubelet.AuthTypeNone
	insecure.InsecureSkipVerify = true
	c, err := kubelet.AcquireShared(insecure, kubelet.ServiceAccount{}, testTimeout)
	require.NoError(t, err)
	t.Cleanup(c.Release)
	get(t, c, time.Hour)
	get(t, acquire(t, k.URL, time.Minute), time.Hour)
	assert.Equal(t, int64(3), k.requests.Load(), "TLS settings and the timeout are part of the key")

	get(t, acquire(t, other.URL, testTimeout), time.Hour)
	assert.Equal(t, int64(1), other.requests.Load())
	assert.Equal(t, before+4, kubelet.SharedEntries())
}

func TestSharedReleaseRemovesTheLastReference(t *testing.T) {
	k := newCountingKubelet(t, false)
	before := kubelet.SharedEntries()
	cfg := clientConfig(k.URL)
	cfg.AuthType = kubelet.AuthTypeNone
	a, err := kubelet.AcquireShared(cfg, kubelet.ServiceAccount{}, testTimeout)
	require.NoError(t, err)
	b, err := kubelet.AcquireShared(cfg, kubelet.ServiceAccount{}, testTimeout)
	require.NoError(t, err)
	get(t, a, time.Hour)

	a.Release()
	a.Release()
	assert.Equal(t, before+1, kubelet.SharedEntries(), "a second release of one reference does nothing")
	assert.JSONEq(t, `{"request":1}`, get(t, b, time.Hour))
	b.Release()
	assert.Equal(t, before, kubelet.SharedEntries())

	c, err := kubelet.AcquireShared(cfg, kubelet.ServiceAccount{}, testTimeout)
	require.NoError(t, err)
	defer c.Release()
	assert.JSONEq(t, `{"request":2}`, get(t, c, time.Hour), "a new reference starts without cached responses")
}

func TestAcquireSharedFailsAsNewClient(t *testing.T) {
	before := kubelet.SharedEntries()
	_, err := kubelet.AcquireShared(clientConfig("https://node-1:10250"),
		kubelet.ServiceAccount{TokenFile: missingFile, CAFile: missingFile}, testTimeout)
	require.ErrorContains(t, err, "ca_file")
	assert.Equal(t, before, kubelet.SharedEntries())
}
