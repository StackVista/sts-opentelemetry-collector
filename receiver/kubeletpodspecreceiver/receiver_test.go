package kubeletpodspecreceiver //nolint:testpackage // Uses the unexported fixture helpers.

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.uber.org/zap"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet/kubelettest"
)

func TestFactory(t *testing.T) {
	factory := NewFactory()
	assert.Equal(t, typeStr, factory.Type().String())
	require.NoError(t, componenttest.CheckConfigStruct(factory.CreateDefaultConfig()))

	cfg, _ := factory.CreateDefaultConfig().(*Config)
	cfg.AuthType = "tls"
	_, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(factory.Type()), cfg, consumertest.NewNop())
	assert.Error(t, err)
}

func TestReceiverScrapesTheKubelet(t *testing.T) {
	body, err := os.ReadFile("testdata/pods.json")
	require.NoError(t, err)
	srv := kubelettest.NewServer(t, kubelet.PodsPath, string(body), kubelettest.Token)

	factory := NewFactory()
	cfg, _ := factory.CreateDefaultConfig().(*Config)
	cfg.Endpoint = srv.URL
	cfg.CollectionInterval = 10 * time.Millisecond
	s := newPodScraper(cfg, kubelettest.ServiceAccount(t, srv.Server), zap.NewNop())
	s.now = func() time.Time { return goldenNow }
	require.NoError(t, s.start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, s.shutdown(context.Background())) })
	md, err := s.scrape(context.Background())
	require.NoError(t, err)
	assert.Equal(t, podMetrics(fixturePods(t), goldenNow, cfg.PodExpirationDuration), md)
}

func TestReceiverSendsEachCollection(t *testing.T) {
	body, err := os.ReadFile("testdata/pods.json")
	require.NoError(t, err)
	srv := kubelettest.NewServer(t, kubelet.PodsPath, string(body), "")

	factory := NewFactory()
	cfg, _ := factory.CreateDefaultConfig().(*Config)
	cfg.Endpoint = srv.URL
	cfg.AuthType = kubelet.AuthTypeNone
	cfg.InsecureSkipVerify = true
	cfg.CollectionInterval = 10 * time.Millisecond
	cfg.PodExpirationDuration = 0
	sink := new(consumertest.MetricsSink)
	rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(factory.Type()), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, rcv.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, rcv.Shutdown(context.Background())) })

	require.Eventually(t, func() bool { return len(sink.AllMetrics()) >= 2 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, podMetrics(fixturePods(t), time.Now(), 0).DataPointCount(), sink.AllMetrics()[1].DataPointCount())
}

func TestScrapeRejectsInvalidJSON(t *testing.T) {
	srv := kubelettest.NewServer(t, kubelet.PodsPath, `{"items": [`, kubelettest.Token)
	cfg, _ := createDefaultConfig().(*Config)
	cfg.Endpoint = srv.URL
	s := newPodScraper(cfg, kubelettest.ServiceAccount(t, srv.Server), zap.NewNop())
	_, err := s.scrape(context.Background())
	require.ErrorContains(t, err, "not started")
	require.NoError(t, s.start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, s.shutdown(context.Background())) })
	_, err = s.scrape(context.Background())
	require.ErrorContains(t, err, "decode")

	srv.SetBody(`{"items":[]}`)
	_, err = s.scrape(context.Background())
	require.NoError(t, err, "a response that failed to decode is not reused")
}

func TestReceiverSharesPodsWithOtherComponents(t *testing.T) {
	body, err := os.ReadFile("testdata/pods.json")
	require.NoError(t, err)
	srv := kubelettest.NewServer(t, kubelet.PodsPath, string(body), kubelettest.Token)
	sa := kubelettest.ServiceAccount(t, srv.Server)

	cfg, _ := createDefaultConfig().(*Config)
	cfg.Endpoint = srv.URL
	s := newPodScraper(cfg, sa, zap.NewNop())
	require.NoError(t, s.start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, s.shutdown(context.Background())) })
	_, err = s.scrape(context.Background())
	require.NoError(t, err)

	other, err := kubelet.AcquireShared(cfg.ClientConfig, sa, cfg.Timeout, zap.NewNop())
	require.NoError(t, err)
	t.Cleanup(other.Release)
	require.NoError(t, other.Get(context.Background(), kubelet.PodsPath, time.Minute, func([]byte) error { return nil }))
	_, err = s.scrape(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), srv.Requests())
}
