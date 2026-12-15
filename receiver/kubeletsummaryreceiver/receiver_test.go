package kubeletsummaryreceiver //nolint:testpackage // Uses the unexported fixture helpers.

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
	body, err := os.ReadFile("testdata/summary.json")
	require.NoError(t, err)
	srv := kubelettest.NewServer(t, kubelet.SummaryPath, string(body), kubelettest.Token)

	cfg, _ := createDefaultConfig().(*Config)
	cfg.Endpoint = srv.URL
	s := newSummaryScraper(cfg, kubelettest.ServiceAccount(t, srv.Server))
	s.now = testNow
	require.NoError(t, s.start(context.Background(), componenttest.NewNopHost()))
	md, err := s.scrape(context.Background())
	require.NoError(t, err)
	assert.Equal(t, summaryMetrics(fixtureSummary(t, "testdata/summary.json"), testNow()), md)
	assert.Equal(t, 2, md.DataPointCount())

	assert.Zero(t, srv.ClosedConnections())
	require.NoError(t, s.shutdown(context.Background()))
	require.Eventually(t, func() bool { return srv.ClosedConnections() == 1 }, 5*time.Second, time.Millisecond,
		"shutdown closes the idle connection")
}

func TestReceiverSendsEachCollection(t *testing.T) {
	body, err := os.ReadFile("testdata/summary.json")
	require.NoError(t, err)
	srv := kubelettest.NewServer(t, kubelet.SummaryPath, string(body), "")

	factory := NewFactory()
	cfg, _ := factory.CreateDefaultConfig().(*Config)
	cfg.Endpoint = srv.URL
	cfg.AuthType = kubelet.AuthTypeNone
	cfg.InsecureSkipVerify = true
	cfg.CollectionInterval = 10 * time.Millisecond
	sink := new(consumertest.MetricsSink)
	rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(factory.Type()), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, rcv.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, rcv.Shutdown(context.Background())) })

	require.Eventually(t, func() bool { return len(sink.AllMetrics()) >= 2 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 2, sink.AllMetrics()[1].DataPointCount())
}

func TestScrapeRejectsInvalidJSON(t *testing.T) {
	srv := kubelettest.NewServer(t, kubelet.SummaryPath, `{"node": {`, kubelettest.Token)
	cfg, _ := createDefaultConfig().(*Config)
	cfg.Endpoint = srv.URL
	s := newSummaryScraper(cfg, kubelettest.ServiceAccount(t, srv.Server))
	_, err := s.scrape(context.Background())
	require.ErrorContains(t, err, "not started")
	require.NoError(t, s.shutdown(context.Background()), "shutdown without a start")
	require.NoError(t, s.start(context.Background(), componenttest.NewNopHost()))
	_, err = s.scrape(context.Background())
	require.ErrorContains(t, err, "decode")
}
