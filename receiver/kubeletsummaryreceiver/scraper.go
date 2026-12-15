package kubeletsummaryreceiver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

type summaryScraper struct {
	cfg    *Config
	sa     kubelet.ServiceAccount
	client *kubelet.Client
	now    func() time.Time
}

func newSummaryScraper(cfg *Config, sa kubelet.ServiceAccount) *summaryScraper {
	return &summaryScraper{cfg: cfg, sa: sa, now: time.Now}
}

func (s *summaryScraper) start(context.Context, component.Host) error {
	client, err := kubelet.NewClient(s.cfg.ClientConfig, s.sa)
	if err != nil {
		return fmt.Errorf("cannot create the kubelet client: %w", err)
	}
	s.client = client
	return nil
}

func (s *summaryScraper) shutdown(context.Context) error {
	if s.client != nil {
		s.client.CloseIdleConnections()
	}
	return nil
}

func (s *summaryScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.client == nil {
		return pmetric.NewMetrics(), errors.New("the kubelet client is not started")
	}
	body, err := s.client.Get(ctx, kubelet.SummaryPath)
	if err != nil {
		return pmetric.NewMetrics(), err
	}
	var sum summary
	if err := json.Unmarshal(body, &sum); err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("cannot decode the kubelet stats summary: %w", err)
	}
	return summaryMetrics(&sum, s.now()), nil
}
