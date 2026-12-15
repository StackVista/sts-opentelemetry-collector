package kubelet

import (
	"context"
	"errors"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

// SharedClient is a reference to a process-wide client for one kubelet
// connection, so components in the same collector that read the same path
// share requests. Release it on shutdown.
type SharedClient struct {
	entry    *sharedEntry
	timeout  time.Duration
	released atomic.Bool
}

type sharedEntry struct {
	conn    connection
	client  *Client
	ctx     context.Context //nolint:containedctx // The last Release cancels it, ending detached requests.
	cancel  context.CancelFunc
	fetches sync.WaitGroup
	refs    map[*SharedClient]struct{} // Guarded by registryMu.
	// timeout is the largest timeout of the references, in nanoseconds.
	timeout atomic.Int64

	mu     sync.Mutex
	closed bool
	paths  map[string]*sharedPath
}

type sharedPath struct {
	cached, inflight *sharedFetch
}

type sharedFetch struct {
	done    chan struct{}
	started time.Time
	body    []byte
	err     error
}

var errReleased = errors.New("the shared kubelet client is released")

//nolint:gochecknoglobals // Sharing between components of one collector process is the purpose.
var (
	registryMu sync.Mutex
	registry   = map[connection]*sharedEntry{}
	// fallbackTimeout bounds shared requests when no reference has a timeout,
	// as a detached request would otherwise hold a hung connection for good.
	fallbackTimeout = time.Minute
)

// AcquireShared returns a reference to the shared client for the connection,
// creating it as NewClient does, and logs whether it joined an existing one.
// A shared request runs detached from its callers, bounded by the largest
// timeout of the current references.
func AcquireShared(
	cfg ClientConfig, sa ServiceAccount, timeout time.Duration, logger *zap.Logger,
) (*SharedClient, error) {
	conn, err := resolve(cfg, sa)
	if err != nil {
		return nil, err
	}
	registryMu.Lock()
	defer registryMu.Unlock()
	e, joined := registry[conn]
	if !joined {
		client, err := newClient(conn)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithCancel(context.Background())
		e = &sharedEntry{
			conn: conn, client: client, ctx: ctx, cancel: cancel,
			refs: map[*SharedClient]struct{}{}, paths: map[string]*sharedPath{},
		}
		registry[conn] = e
	}
	s := &SharedClient{entry: e, timeout: timeout}
	e.refs[s] = struct{}{}
	e.updateTimeoutLocked()

	msg := "Created a shared kubelet client"
	if joined {
		msg = "Joined the shared kubelet client"
	}
	logger.Info(msg,
		zap.String("endpoint", redacted(conn.baseURL)),
		zap.String("auth_type", conn.authType),
		zap.String("ca_file", conn.caFile),
		zap.Bool("insecure_skip_verify", conn.insecureSkipVerify),
		zap.Int("references", len(e.refs)))
	return s, nil
}

func (e *sharedEntry) updateTimeoutLocked() {
	var largest time.Duration
	for ref := range e.refs {
		largest = max(largest, ref.timeout)
	}
	e.timeout.Store(int64(largest))
}

func (e *sharedEntry) requestTimeout() time.Duration {
	if t := time.Duration(e.timeout.Load()); t > 0 {
		return t
	}
	return fallbackTimeout
}

// Get passes decode the body of path, from a response whose request started
// less than maxAge ago, or else from the request in flight or a new one. A
// response stays cached until it expires or a decode of it fails; a failed
// request is returned to its waiters only. decode must not keep or modify the
// body.
func (s *SharedClient) Get(ctx context.Context, path string, maxAge time.Duration, decode func([]byte) error) error {
	if s.released.Load() {
		return errReleased
	}
	e := s.entry
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errReleased
	}
	p, ok := e.paths[path]
	if !ok {
		p = &sharedPath{}
		e.paths[path] = p
	}
	f := p.cached
	if f == nil || time.Since(f.started) >= maxAge {
		f = p.inflight
		if f == nil {
			f = &sharedFetch{done: make(chan struct{}), started: time.Now()}
			p.inflight = f
			e.fetches.Add(1)
			go e.fetch(path, p, f)
		}
	}
	e.mu.Unlock()

	select {
	case <-f.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if f.err != nil {
		return f.err
	}
	if err := decode(f.body); err != nil {
		e.mu.Lock()
		if p.cached == f {
			p.cached = nil
		}
		e.mu.Unlock()
		return err
	}
	return nil
}

func (e *sharedEntry) fetch(path string, p *sharedPath, f *sharedFetch) {
	defer e.fetches.Done()
	ctx, cancel := context.WithTimeout(e.ctx, e.requestTimeout())
	defer cancel()
	f.body, f.err = e.client.Get(ctx, path)
	e.mu.Lock()
	if f.err == nil {
		p.cached = f
	}
	p.inflight = nil
	e.mu.Unlock()
	close(f.done)
}

// Release drops the reference. The last one removes the shared client and its
// cached responses, ends the requests in flight and closes idle connections.
// Further calls do nothing.
func (s *SharedClient) Release() {
	if s == nil || !s.released.CompareAndSwap(false, true) {
		return
	}
	e := s.entry
	registryMu.Lock()
	delete(e.refs, s)
	last := len(e.refs) == 0
	if last {
		delete(registry, e.conn)
	} else {
		e.updateTimeoutLocked()
	}
	registryMu.Unlock()
	if !last {
		return
	}
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	e.cancel()
	e.fetches.Wait()
	e.client.CloseIdleConnections()
}

func redacted(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "<unparseable>"
	}
	return u.Redacted()
}
