package kubeletsummaryreceiver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pmetric"
	statsv1alpha1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

type summaryScraper struct {
	cfg    *Config
	sa     serviceAccountFiles
	client *kubeletClient
	now    func() time.Time
}

func newSummaryScraper(cfg *Config, sa serviceAccountFiles) *summaryScraper {
	return &summaryScraper{cfg: cfg, sa: sa, now: time.Now}
}

func (s *summaryScraper) start(context.Context, component.Host) error {
	client, err := newKubeletClient(s.cfg, s.sa)
	if err != nil {
		return fmt.Errorf("cannot create the kubelet client: %w", err)
	}
	s.client = client
	return nil
}

func (s *summaryScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.client == nil {
		return pmetric.NewMetrics(), errors.New("the kubelet client is not started")
	}
	body, err := s.client.summary(ctx)
	if err != nil {
		return pmetric.NewMetrics(), err
	}
	var summary statsv1alpha1.Summary
	if err := json.Unmarshal(body, &summary); err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("cannot decode the kubelet stats summary: %w", err)
	}
	return summaryMetrics(&summary, s.now()), nil
}
