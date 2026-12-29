package clickhousestsexporter

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/cespare/xxhash/v2"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.uber.org/zap"
)

// A nil index slice selects all rows in their original order.
type rowBatch[T any] struct {
	rows    []T
	indexes []int
}

func (b rowBatch[T]) all(yield func(*T) bool) {
	if b.indexes == nil {
		for i := range b.rows {
			if !yield(&b.rows[i]) {
				return
			}
		}
		return
	}
	for _, i := range b.indexes {
		if !yield(&b.rows[i]) {
			return
		}
	}
}

type shardRouter[T any] struct {
	cluster  string
	interval time.Duration
	logger   *zap.Logger
	discover func(context.Context) ([][]string, error)
	open     func(string) (driver.Conn, error)
	traceID  func(*T) pcommon.TraceID
	write    func(context.Context, driver.Conn, rowBatch[T]) error

	mu     sync.RWMutex // In-flight writes retain their replica pools until the batch completes.
	shards [][]string
	conns  map[string]driver.Conn
	next   atomic.Uint64
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newShardRouter[T any](cfg *Config, seed driver.Conn, logger *zap.Logger, traceID func(*T) pcommon.TraceID,
	write func(context.Context, driver.Conn, rowBatch[T]) error) (*shardRouter[T], error) {
	dsn, err := cfg.BuildDSN(cfg.Database)
	if err != nil {
		return nil, err
	}
	opts, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	if opts.Protocol != clickhouse.Native {
		return nil, errors.New("shard_cluster requires a native ClickHouse endpoint")
	}
	interval := cfg.ShardRefreshInterval
	if interval < 0 {
		return nil, errors.New("shard_refresh_interval must be nonnegative")
	}
	if interval == 0 {
		interval = time.Minute
	}
	return &shardRouter[T]{
		cluster: cfg.ShardCluster, interval: interval, logger: logger, traceID: traceID, write: write,
		discover: func(ctx context.Context) ([][]string, error) { return discoverShards(ctx, seed, cfg.ShardCluster) },
		open: func(addr string) (driver.Conn, error) {
			replica := *opts
			replica.Addr = []string{addr}
			replica.DialStrategy = dialReplica
			return clickhouse.Open(&replica)
		},
	}, nil
}

type replicaDialDeadlineKey struct{}

func dialReplica(
	ctx context.Context, id int, opts *clickhouse.Options, dial clickhouse.Dial,
) (clickhouse.DialResult, error) {
	deadline, hasDeadline := ctx.Deadline()
	if share, ok := ctx.Value(replicaDialDeadlineKey{}).(time.Time); ok && (!hasDeadline || share.Before(deadline)) {
		deadline, hasDeadline = share, true
	}
	if hasDeadline {
		// The native driver applies DialTimeout separately to TCP/TLS setup and the ClickHouse handshake.
		phaseTimeout := time.Until(deadline) / 2
		if phaseTimeout <= 0 {
			return clickhouse.DialResult{}, context.DeadlineExceeded
		}
		local := *opts
		local.DialTimeout = min(opts.DialTimeout, phaseTimeout)
		opts = &local
	}
	return clickhouse.DefaultDialStrategy(ctx, id, opts, dial)
}

func discoverShards(ctx context.Context, seed driver.Conn, cluster string) ([][]string, error) {
	rows, err := seed.Query(ctx, `SELECT shard_num, host_name, port FROM system.clusters
		WHERE cluster = ? ORDER BY shard_num, replica_num`, cluster)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var shards [][]string
	for rows.Next() {
		var shard uint32
		var host string
		var port uint16
		if err := rows.Scan(&shard, &host, &port); err != nil {
			return nil, err
		}
		if int(shard) == len(shards)+1 {
			shards = append(shards, nil)
		}
		if shard == 0 || int(shard) != len(shards) || host == "" || port == 0 {
			return nil, fmt.Errorf("invalid replica for shard %d", shard)
		}
		shards[shard-1] = append(shards[shard-1], net.JoinHostPort(host, strconv.Itoa(int(port))))
	}
	return shards, rows.Err()
}

func (r *shardRouter[T]) refresh(ctx context.Context) error {
	shards, err := r.discover(ctx)
	if err != nil {
		return err
	}
	if len(shards) == 0 {
		return fmt.Errorf("no shards found for ClickHouse cluster %q", r.cluster)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	conns := make(map[string]driver.Conn)
	var opened []driver.Conn
	for _, replicas := range shards {
		for _, addr := range replicas {
			if conns[addr] != nil {
				continue
			}
			conn := r.conns[addr]
			if conn == nil {
				conn, err = r.open(addr)
				if err != nil {
					for _, c := range opened {
						_ = c.Close()
					}
					return err
				}
				opened = append(opened, conn)
			}
			conns[addr] = conn
		}
	}
	for addr, conn := range r.conns {
		if conns[addr] == nil {
			_ = conn.Close()
		}
	}
	r.shards, r.conns = shards, conns
	return nil
}

func (r *shardRouter[T]) start(ctx context.Context) error {
	if err := r.refresh(ctx); err != nil {
		return fmt.Errorf("discover ClickHouse shards: %w", err)
	}
	runCtx, cancel := context.WithCancel(context.Background()) // #nosec G118 -- close cancels the refresh loop.
	r.cancel = cancel
	r.wg.Go(func() {
		ticker := time.NewTicker(r.interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				if err := r.refresh(runCtx); err != nil && runCtx.Err() == nil {
					r.logger.Warn("ClickHouse topology refresh failed", zap.String("cluster", r.cluster), zap.Error(err))
				}
			}
		}
	})
	return nil
}

func (r *shardRouter[T]) close() error {
	if r.cancel != nil {
		r.cancel()
		r.wg.Wait()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var err error
	for _, conn := range r.conns {
		err = errors.Join(err, conn.Close())
	}
	r.shards, r.conns = nil, nil
	return err
}

// Jump consistent hash only remaps keys to the new bucket when a shard is appended.
func (r *shardRouter[T]) shardFor(id pcommon.TraceID, count int) int {
	if id.IsEmpty() {
		// count is a positive slice length, so the remainder also fits in int.
		return int((r.next.Add(1) - 1) % uint64(count)) // #nosec G115
	}
	key := xxhash.Sum64(id[:])
	var bucket, next int64
	for next < int64(count) {
		bucket = next
		key = key*2862933555777941757 + 1
		next = int64(float64(bucket+1) * (float64(1<<31) / float64((key>>33)+1)))
	}
	return int(bucket)
}

func (r *shardRouter[T]) push(ctx context.Context, rows []T) (rowBatch[T], error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.shards) == 0 {
		return rowBatch[T]{rows: rows}, errors.New("ClickHouse shard topology is unavailable")
	}
	if len(r.shards) == 1 {
		if err := r.writeShard(ctx, 0, rowBatch[T]{rows: rows}); err != nil {
			return rowBatch[T]{rows: rows}, err
		}
		return rowBatch[T]{}, nil
	}
	batches := make([][]int, len(r.shards))
	for i := range rows {
		shard := r.shardFor(r.traceID(&rows[i]), len(batches))
		if batches[shard] == nil {
			batches[shard] = make([]int, 0, len(rows)/len(batches))
		}
		batches[shard] = append(batches[shard], i)
	}
	// A slow shard must not exhaust the export timeout for healthy shards.
	var wg sync.WaitGroup
	errs := make([]error, len(batches))
	for shard, batch := range batches {
		if len(batch) > 0 {
			wg.Go(func() { errs[shard] = r.writeShard(ctx, shard, rowBatch[T]{rows: rows, indexes: batch}) })
		}
	}
	wg.Wait()
	failedCount := 0
	for shard, err := range errs {
		if err != nil {
			failedCount += len(batches[shard])
		}
	}
	if failedCount == 0 {
		return rowBatch[T]{}, nil
	}
	writeErr := errors.Join(errs...)
	if failedCount == len(rows) {
		return rowBatch[T]{rows: rows}, writeErr
	}
	failed := make([]int, 0, failedCount)
	for shard, err := range errs {
		if err != nil {
			failed = append(failed, batches[shard]...)
		}
	}
	return rowBatch[T]{rows: rows, indexes: failed}, writeErr
}

func (r *shardRouter[T]) writeShard(ctx context.Context, shard int, batch rowBatch[T]) error {
	replicas := r.shards[shard]
	start := rand.IntN(len(replicas)) //nolint:gosec // Random load balancing.
	var failures error
	for offset := range replicas {
		if err := ctx.Err(); err != nil {
			return err
		}
		addr := replicas[(start+offset)%len(replicas)]
		attempt := ctx
		if left := len(replicas) - offset; left > 1 {
			if end, ok := ctx.Deadline(); ok {
				now := time.Now()
				dialEnd := now.Add(end.Sub(now) / time.Duration(left))
				attempt = context.WithValue(ctx, replicaDialDeadlineKey{}, dialEnd)
			}
		}
		if err := r.write(attempt, r.conns[addr], batch); err != nil {
			failures = errors.Join(failures, fmt.Errorf("replica %s: %w", addr, err))
		} else {
			return nil
		}
	}
	return fmt.Errorf("ClickHouse shard %d: %w", shard+1, failures)
}
