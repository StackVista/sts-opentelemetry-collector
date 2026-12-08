package logsagent_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stackvista/sts-opentelemetry-collector/common/logsagent"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/attribute"
)

func helperExporter(t *testing.T, push consumer.ConsumeLogsFunc, options ...exporterhelper.Option) exporter.Logs {
	t.Helper()
	set := exporter.Settings{
		ID:                component.MustNewID("testexporter"),
		TelemetrySettings: componenttest.NewNopTelemetrySettings(),
	}
	options = append([]exporterhelper.Option{exporterhelper.WithTimeout(exporterhelper.TimeoutConfig{})}, options...)
	exp, err := exporterhelper.NewLogs(context.Background(), set, struct{}{}, push, options...)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, exp.Shutdown(context.Background())) })
	return exp
}

func TestActualHelperTerminalClassifications(t *testing.T) {
	for _, mode := range []logsagent.Mode{logsagent.PromtailMode, logsagent.OTELNativeMode} {
		t.Run(string(mode), func(t *testing.T) {
			for _, tc := range []struct {
				name       string
				failure    error
				retryLimit time.Duration
				lifetime   time.Duration
				prefix     string
				outcome    string
			}{
				{
					name: "retry exhausted", failure: errors.New("unavailable"),
					retryLimit: time.Millisecond, lifetime: time.Second,
					prefix: "no more retries left: ", outcome: "retry_exhausted",
				},
				{
					name: "attempt timeout exhausts retries", failure: context.DeadlineExceeded,
					retryLimit: time.Millisecond, lifetime: time.Second,
					prefix: "no more retries left: ", outcome: "retry_exhausted",
				},
				{
					name: "next retry beyond lifetime", failure: errors.New("unavailable"),
					retryLimit: time.Minute, lifetime: 50 * time.Millisecond,
					prefix: "request will be cancelled before next retry: ", outcome: "deadline_expired",
				},
				{
					name: "permanent", failure: consumererror.NewPermanent(errors.New("rejected")),
					retryLimit: time.Second, lifetime: time.Second,
					prefix: "not retryable error: ", outcome: "permanent_rejection",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					retry := configretry.NewDefaultBackOffConfig()
					retry.InitialInterval, retry.MaxInterval = 200*time.Millisecond, 200*time.Millisecond
					retry.RandomizationFactor = 0
					retry.MaxElapsedTime = tc.retryLimit
					exp := helperExporter(t, func(context.Context, plog.Logs) error { return tc.failure },
						exporterhelper.WithRetry(retry))
					cfg := deliveryDefaults(t)
					cfg.ExportLifetime = tc.lifetime
					ctrl := &controllerStub{mode: mode, bound: time.Millisecond}
					c, reader := newDelivery(t, cfg, ctrl, exp)
					before := time.Now()
					err := c.ConsumeLogs(context.Background(), logsData())
					require.Error(t, err)
					require.True(t, strings.HasPrefix(err.Error(), tc.prefix), "unexpected helper error: %v", err)
					if tc.outcome == "deadline_expired" {
						require.Less(t, time.Since(before), cfg.ExportLifetime)
						require.EqualValues(t, 1, ctrl.observer.Snapshot().DeadlineExpired)
					} else {
						require.Zero(t, ctrl.observer.Snapshot().DeadlineExpired)
					}
					require.EqualValues(t, 1, metricSum(t, reader, "stslogsagent.export_requests",
						attribute.String("outcome", tc.outcome)))
				})
			}
		})
	}
}

func TestHelperLifetimeExpiryDuringAttempt(t *testing.T) {
	for _, mode := range []logsagent.Mode{logsagent.PromtailMode, logsagent.OTELNativeMode} {
		t.Run(string(mode), func(t *testing.T) {
			retry := configretry.NewDefaultBackOffConfig()
			retry.InitialInterval, retry.MaxInterval = 30*time.Millisecond, 30*time.Millisecond
			retry.RandomizationFactor = 0
			retry.MaxElapsedTime = time.Second
			exp := helperExporter(t, func(ctx context.Context, _ plog.Logs) error {
				<-ctx.Done()
				return errors.New("unavailable")
			}, exporterhelper.WithRetry(retry))
			cfg := deliveryDefaults(t)
			cfg.ExportLifetime = 20 * time.Millisecond
			ctrl := &controllerStub{mode: mode, bound: time.Millisecond}
			c, reader := newDelivery(t, cfg, ctrl, exp)
			require.Error(t, c.ConsumeLogs(context.Background(), logsData()))
			require.EqualValues(t, 1, ctrl.observer.Snapshot().DeadlineExpired)
			require.EqualValues(t, 1, metricSum(t, reader, "stslogsagent.export_requests",
				attribute.String("outcome", "deadline_expired")))
		})
	}
}

func TestHelperRetryRecovery(t *testing.T) {
	for _, mode := range []logsagent.Mode{logsagent.PromtailMode, logsagent.OTELNativeMode} {
		t.Run(string(mode), func(t *testing.T) {
			retry := configretry.NewDefaultBackOffConfig()
			retry.InitialInterval, retry.MaxInterval = time.Millisecond, time.Millisecond
			retry.MaxElapsedTime = time.Second
			attempts := 0
			exp := helperExporter(t, func(context.Context, plog.Logs) error {
				attempts++
				if attempts < 3 {
					return errors.New("unavailable")
				}
				return nil
			}, exporterhelper.WithRetry(retry))
			ctrl := &controllerStub{mode: mode, bound: time.Second}
			c, reader := newDelivery(t, deliveryDefaults(t), ctrl, exp)
			require.NoError(t, c.ConsumeLogs(context.Background(), logsData()))
			require.Equal(t, 3, attempts)
			require.EqualValues(t, 1, metricSum(t, reader, "stslogsagent.export_requests",
				attribute.String("outcome", "acknowledged")))
		})
	}
}

func TestQueueWaiterStaysBlockedUntilWorkerCompletes(t *testing.T) {
	for _, mode := range []logsagent.Mode{logsagent.PromtailMode, logsagent.OTELNativeMode} {
		t.Run(string(mode), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				entered := make(chan struct{})
				release := make(chan struct{})
				releaseWorker := sync.OnceFunc(func() { close(release) })
				defer releaseWorker()
				queue := exporterhelper.NewDefaultQueueConfig()
				queue.QueueSize, queue.NumConsumers = 1, 1
				queue.WaitForResult, queue.BlockOnOverflow = true, true
				exp := helperExporter(t, func(context.Context, plog.Logs) error {
					close(entered)
					<-release
					return nil
				}, exporterhelper.WithQueue(configoptional.Some(queue)))
				cfg := deliveryDefaults(t)
				cfg.MaxConcurrentCalls = 1
				cfg.ExportLifetime = 50 * time.Millisecond
				ctrl := &controllerStub{mode: mode, bound: time.Millisecond}
				c, reader := newDelivery(t, cfg, ctrl, exp)
				result := make(chan error, 1)
				go func() { result <- c.ConsumeLogs(t.Context(), logsData()) }()
				<-entered
				ctrl.drain(time.Now().Add(cfg.ExportLifetime))

				time.Sleep(cfg.ExportLifetime)
				synctest.Wait()
				require.Equal(t, logsagent.ExportSnapshot{Outstanding: 1}, ctrl.observer.Snapshot())

				releaseWorker()
				require.ErrorIs(t, <-result, context.DeadlineExceeded)
				require.NoError(t, c.Shutdown(t.Context()))
				require.Equal(t, logsagent.ExportSnapshot{Failed: 1, DeadlineExpired: 1}, ctrl.observer.Snapshot())
				require.EqualValues(t, 1, metricSum(t, reader, "stslogsagent.export_requests",
					attribute.String("outcome", "deadline_expired"), attribute.Bool("draining", true)))
			})
		})
	}
}
