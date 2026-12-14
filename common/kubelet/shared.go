package kubelet

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// SharedClient is a reference to a process-wide client for one kubelet
// connection, so components in the same collector that read the same path
// share requests. Release it on shutdown.
type SharedClient struct {
	entry    *sharedEntry
	released atomic.Bool
}

// sharedKey holds the timeout too: a shared request runs detached from its
// callers, bounded by that timeout.
type sharedKey struct {
	conn    connection
	timeout time.Duration
}

type sharedEntry struct {
	key    sharedKey
	client *Client
	refs   int // Guarded by registryMu.

	mu    sync.Mutex
	paths map[string]*sharedPath
}

type sharedPath struct {
	body      []byte
	fetchedAt time.Time
	inflight  *sharedFetch
}

type sharedFetch struct {
	done chan struct{}
	body []byte
	err  error
}

//nolint:gochecknoglobals // Sharing between components of one collector process is the purpose.
var (
	registryMu sync.Mutex
	registry   = map[sharedKey]*sharedEntry{}
)

// AcquireShared returns a reference to the shared client for the connection,
// creating it as NewClient does. timeout bounds each request; zero leaves it
// unbounded.
func AcquireShared(cfg ClientConfig, sa ServiceAccount, timeout time.Duration) (*SharedClient, error) {
	conn, err := resolve(cfg, sa)
	if err != nil {
		return nil, err
	}
	key := sharedKey{conn: conn, timeout: timeout}
	registryMu.Lock()
	defer registryMu.Unlock()
	if e, ok := registry[key]; ok {
		e.refs++
		return &SharedClient{entry: e}, nil
	}
	client, err := newClient(conn)
	if err != nil {
		return nil, err
	}
	e := &sharedEntry{key: key, client: client, refs: 1, paths: map[string]*sharedPath{}}
	registry[key] = e
	return &SharedClient{entry: e}, nil
}

// Get returns the body of path, from a response whose request started less
// than maxAge ago, or else from the request in flight or a new one. A failed
// request is returned to its waiters only. Callers must not modify the body.
func (s *SharedClient) Get(ctx context.Context, path string, maxAge time.Duration) ([]byte, error) {
	e := s.entry
	e.mu.Lock()
	p, ok := e.paths[path]
	if !ok {
		p = &sharedPath{}
		e.paths[path] = p
	}
	if p.body != nil && time.Since(p.fetchedAt) < maxAge {
		body := p.body
		e.mu.Unlock()
		return body, nil
	}
	f := p.inflight
	if f == nil {
		f = &sharedFetch{done: make(chan struct{})}
		p.inflight = f
		go e.fetch(context.WithoutCancel(ctx), path, p, f)
	}
	e.mu.Unlock()

	select {
	case <-f.done:
		return f.body, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (e *sharedEntry) fetch(ctx context.Context, path string, p *sharedPath, f *sharedFetch) {
	started := time.Now()
	if e.key.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.key.timeout)
		defer cancel()
	}
	f.body, f.err = e.client.Get(ctx, path)
	e.mu.Lock()
	if f.err == nil {
		p.body, p.fetchedAt = f.body, started
	}
	p.inflight = nil
	e.mu.Unlock()
	close(f.done)
}

// Release drops the reference; the last one removes the shared client and its
// cached responses. Further calls do nothing.
func (s *SharedClient) Release() {
	if s == nil || !s.released.CompareAndSwap(false, true) {
		return
	}
	registryMu.Lock()
	defer registryMu.Unlock()
	e := s.entry
	e.refs--
	if e.refs == 0 {
		delete(registry, e.key)
		e.client.closeIdleConnections()
	}
}
