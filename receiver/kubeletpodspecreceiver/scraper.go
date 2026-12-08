package kubeletpodspecreceiver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pmetric"
	corev1 "k8s.io/api/core/v1"
)

type podScraper struct {
	cfg    *Config
	sa     serviceAccountFiles
	client *kubeletClient
	now    func() time.Time
}

func newPodScraper(cfg *Config, sa serviceAccountFiles) *podScraper {
	return &podScraper{cfg: cfg, sa: sa, now: time.Now}
}

func (s *podScraper) start(context.Context, component.Host) error {
	client, err := newKubeletClient(s.cfg, s.sa)
	if err != nil {
		return fmt.Errorf("cannot create the kubelet client: %w", err)
	}
	s.client = client
	return nil
}

func (s *podScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.client == nil {
		return pmetric.NewMetrics(), errors.New("the kubelet client is not started")
	}
	body, err := s.client.pods(ctx)
	if err != nil {
		return pmetric.NewMetrics(), err
	}
	var list corev1.PodList
	if err := json.Unmarshal(body, &list); err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("cannot decode the kubelet pod list: %w", err)
	}
	return podMetrics(list.Items, s.now(), s.cfg.PodExpirationDuration), nil
}
