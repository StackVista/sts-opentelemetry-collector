package kubelet_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet/kubelettest"
)

const testTimeout = 5 * time.Second

// countingKubelet answers /pods with the request number, failing while
// failures remain, answering malformed JSON while malformed remain, and holding
// each request until gate is closed.
type countingKubelet struct {
	*httptest.Server
	requests  atomic.Int64
	failures  atomic.Int64
	malformed atomic.Int64
	aborted   atomic.Int64
	mu        sync.Mutex
	gate      chan struct{}
}

func newCountingKubelet(t *testing.T, held bool) *countingKubelet {
	t.Helper()
	k := &countingKubelet{gate: make(chan struct{})}
	if !held {
		close(k.gate)
	}
	k.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := k.requests.Add(1)
		k.mu.Lock()
		gate := k.gate
		k.mu.Unlock()
		select {
		case <-gate:
		case <-r.Context().Done():
			k.aborted.Add(1)
			return
		}
		if k.failures.Add(-1) >= 0 {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		if k.malformed.Add(-1) >= 0 {
			_, _ = fmt.Fprintf(w, `{"request":%d`, n)
			return
		}
		_, _ = fmt.Fprintf(w, `{"request":%d}`, n)
	}))
	t.Cleanup(k.Close)
	return k
}

// hold holds the requests that follow until the new gate is closed.
func (k *countingKubelet) hold() chan struct{} {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.gate = make(chan struct{})
	return k.gate
}

func noAuth(endpoint string) kubelet.ClientConfig {
	cfg := clientConfig(endpoint)
	cfg.AuthType = kubelet.AuthTypeNone
	return cfg
}

func acquire(t *testing.T, endpoint string, timeout time.Duration) *kubelet.SharedClient {
	t.Helper()
	c, err := kubelet.AcquireShared(noAuth(endpoint), kubelet.ServiceAccount{}, timeout, zap.NewNop())
	require.NoError(t, err)
	t.Cleanup(c.Release)
	return c
}

// read gets PodsPath, rejecting malformed JSON as a consumer's decode does.
func read(ctx context.Context, c *kubelet.SharedClient, maxAge time.Duration) (string, error) {
	var body string
	err := c.Get(ctx, kubelet.PodsPath, maxAge, func(b []byte) error {
		if !json.Valid(b) {
			return errors.New("malformed")
		}
		body = string(b)
		return nil
	})
	return body, err
}

func get(t *testing.T, c *kubelet.SharedClient, maxAge time.Duration) string {
	t.Helper()
	body, err := read(context.Background(), c, maxAge)
	require.NoError(t, err)
	return body
}

func TestSharedConcurrentCallersShareOneRequest(t *testing.T) {
	k := newCountingKubelet(t, true)
	a, b := acquire(t, k.URL, testTimeout), acquire(t, k.URL, testTimeout)

	var wg sync.WaitGroup
	bodies := make([]string, 20)
	errs := make([]error, len(bodies))
	for i := range bodies {
		c := a
		if i%2 == 1 {
			c = b
		}
		wg.Go(func() { bodies[i], errs[i] = read(context.Background(), c, time.Hour) })
	}
	require.Eventually(t, func() bool { return k.requests.Load() == 1 }, testTimeout, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	close(k.gate)
	wg.Wait()

	assert.Equal(t, int64(1), k.requests.Load())
	for i, body := range bodies {
		require.NoError(t, errs[i])
		assert.JSONEq(t, `{"request":1}`, body)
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

	_, err := read(context.Background(), c, time.Hour)
	require.ErrorContains(t, err, "503 Service Unavailable")
	assert.JSONEq(t, `{"request":2}`, get(t, c, time.Hour))

	k.failures.Store(1)
	assert.JSONEq(t, `{"request":2}`, get(t, c, time.Hour), "a cached response is still served")
	_, err = read(context.Background(), c, 0)
	require.ErrorContains(t, err, "503")
	assert.JSONEq(t, `{"request":2}`, get(t, c, time.Hour), "a failure keeps the last response")
}

func TestSharedResponseThatFailsToDecodeIsNotReused(t *testing.T) {
	k := newCountingKubelet(t, false)
	k.malformed.Store(1)
	a, b := acquire(t, k.URL, testTimeout), acquire(t, k.URL, testTimeout)

	_, err := read(context.Background(), a, time.Hour)
	require.ErrorContains(t, err, "malformed")
	assert.JSONEq(t, `{"request":2}`, get(t, b, time.Hour), "another reference reads again")
	assert.JSONEq(t, `{"request":2}`, get(t, a, time.Hour), "a decoded response is cached")
}

func TestSharedRequestOutlivesItsCaller(t *testing.T) {
	k := newCountingKubelet(t, true)
	c := acquire(t, k.URL, testTimeout)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := read(ctx, c, time.Hour)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	done := make(chan string)
	go func() {
		body, _ := read(context.Background(), c, time.Hour)
		done <- body
	}()
	close(k.gate)
	assert.JSONEq(t, `{"request":1}`, <-done, "the second caller joins the first request")
	assert.Equal(t, int64(1), k.requests.Load())
}

func TestSharedHungKubelet(t *testing.T) {
	k := newCountingKubelet(t, true)
	c := acquire(t, k.URL, 50*time.Millisecond)

	for i := range 2 {
		started := time.Now()
		_, err := read(context.Background(), c, time.Hour)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Less(t, time.Since(started), testTimeout)
		assert.Equal(t, int64(i+1), k.requests.Load(), "a later caller starts a new request")
	}
	require.Eventually(t, func() bool { return k.aborted.Load() == 2 }, testTimeout, time.Millisecond)
}

func TestSharedRequestWithoutTimeoutIsBounded(t *testing.T) {
	kubelet.SetFallbackTimeout(t, 50*time.Millisecond)
	k := newCountingKubelet(t, true)
	c := acquire(t, k.URL, 0)
	_, err := read(context.Background(), c, time.Hour)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestSharedRequestUsesTheLargestTimeout(t *testing.T) {
	k := newCountingKubelet(t, true)
	short := acquire(t, k.URL, 50*time.Millisecond)
	long, err := kubelet.AcquireShared(noAuth(k.URL), kubelet.ServiceAccount{}, testTimeout, zap.NewNop())
	require.NoError(t, err)
	t.Cleanup(long.Release)

	done := make(chan error)
	go func() {
		_, err := read(context.Background(), short, time.Hour)
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	close(k.gate)
	require.NoError(t, <-done, "the request is bounded by the longer timeout")

	long.Release()
	gate := k.hold()
	t.Cleanup(func() { close(gate) })
	_, err = read(context.Background(), short, 0)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the released reference's timeout no longer applies")
}

func TestSharedReleaseEndsTheRequestInFlight(t *testing.T) {
	k := newCountingKubelet(t, true)
	c, err := kubelet.AcquireShared(noAuth(k.URL), kubelet.ServiceAccount{}, time.Hour, zap.NewNop())
	require.NoError(t, err)

	done := make(chan error)
	go func() {
		_, err := read(context.Background(), c, time.Hour)
		done <- err
	}()
	require.Eventually(t, func() bool { return k.requests.Load() == 1 }, testTimeout, time.Millisecond)
	c.Release()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Eventually(t, func() bool { return k.aborted.Load() == 1 }, testTimeout, time.Millisecond)
	_, err = read(context.Background(), c, time.Hour)
	require.ErrorContains(t, err, "released")
}

func TestSharedReleaseClosesIdleConnections(t *testing.T) {
	srv := kubelettest.NewServer(t, kubelet.PodsPath, `{}`, kubelettest.Token)
	sa := kubelettest.ServiceAccount(t, srv.Server)
	a, err := kubelet.AcquireShared(clientConfig(srv.URL), sa, testTimeout, zap.NewNop())
	require.NoError(t, err)
	b, err := kubelet.AcquireShared(clientConfig(srv.URL), sa, testTimeout, zap.NewNop())
	require.NoError(t, err)
	get(t, a, 0)

	a.Release()
	time.Sleep(50 * time.Millisecond)
	assert.Zero(t, srv.ClosedConnections(), "a remaining reference keeps the connection")
	b.Release()
	require.Eventually(t, func() bool { return srv.ClosedConnections() == 1 }, testTimeout, time.Millisecond)
}

func TestSharedKeySeparatesConnections(t *testing.T) {
	k, other := newCountingKubelet(t, false), newCountingKubelet(t, false)
	before := kubelet.SharedEntries()

	base := acquire(t, k.URL, testTimeout)
	same := acquire(t, k.URL, time.Minute)
	assert.Equal(t, before+1, kubelet.SharedEntries())
	get(t, base, time.Hour)
	get(t, same, time.Hour)
	assert.Equal(t, int64(1), k.requests.Load(), "the same connection shares, whatever the timeouts")

	insecure := noAuth(k.URL)
	insecure.InsecureSkipVerify = true
	c, err := kubelet.AcquireShared(insecure, kubelet.ServiceAccount{}, testTimeout, zap.NewNop())
	require.NoError(t, err)
	t.Cleanup(c.Release)
	get(t, c, time.Hour)
	assert.Equal(t, int64(2), k.requests.Load(), "TLS settings are part of the key")

	get(t, acquire(t, other.URL, testTimeout), time.Hour)
	assert.Equal(t, int64(1), other.requests.Load())
	assert.Equal(t, before+3, kubelet.SharedEntries())
}

func TestAcquireSharedLogsWhetherItJoined(t *testing.T) {
	srv := kubelettest.NewServer(t, kubelet.PodsPath, `{}`, kubelettest.Token)
	sa := kubelettest.ServiceAccount(t, srv.Server)
	core, logs := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)
	cfg := clientConfig(srv.URL)
	for range 2 {
		c, err := kubelet.AcquireShared(cfg, sa, testTimeout, logger)
		require.NoError(t, err)
		t.Cleanup(c.Release)
	}

	entries := logs.All()
	require.Len(t, entries, 2)
	assert.Equal(t, "Created a shared kubelet client", entries[0].Message)
	assert.Equal(t, "Joined the shared kubelet client", entries[1].Message)
	assert.Equal(t, map[string]any{
		"endpoint":             srv.URL,
		"auth_type":            kubelet.AuthTypeServiceAccount,
		"ca_file":              sa.CAFile,
		"insecure_skip_verify": false,
		"references":           int64(2),
	}, entries[1].ContextMap())
	for _, e := range entries {
		assert.NotContains(t, fmt.Sprint(e.ContextMap()), kubelettest.Token)
	}
}

func TestSharedReleaseRemovesTheLastReference(t *testing.T) {
	k := newCountingKubelet(t, false)
	before := kubelet.SharedEntries()
	cfg := noAuth(k.URL)
	a, err := kubelet.AcquireShared(cfg, kubelet.ServiceAccount{}, testTimeout, zap.NewNop())
	require.NoError(t, err)
	b, err := kubelet.AcquireShared(cfg, kubelet.ServiceAccount{}, testTimeout, zap.NewNop())
	require.NoError(t, err)
	get(t, a, time.Hour)

	a.Release()
	a.Release()
	assert.Equal(t, before+1, kubelet.SharedEntries(), "a second release of one reference does nothing")
	assert.JSONEq(t, `{"request":1}`, get(t, b, time.Hour))
	b.Release()
	assert.Equal(t, before, kubelet.SharedEntries())

	c, err := kubelet.AcquireShared(cfg, kubelet.ServiceAccount{}, testTimeout, zap.NewNop())
	require.NoError(t, err)
	defer c.Release()
	assert.JSONEq(t, `{"request":2}`, get(t, c, time.Hour), "a new reference starts without cached responses")
}

func TestAcquireSharedFailsAsNewClient(t *testing.T) {
	before := kubelet.SharedEntries()
	_, err := kubelet.AcquireShared(clientConfig("https://node-1:10250"),
		kubelet.ServiceAccount{TokenFile: missingFile, CAFile: missingFile}, testTimeout, zap.NewNop())
	require.ErrorContains(t, err, "ca_file")
	assert.Equal(t, before, kubelet.SharedEntries())
}
