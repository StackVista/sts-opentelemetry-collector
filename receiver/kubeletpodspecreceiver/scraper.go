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

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

type podScraper struct {
	cfg *Config
	sa  kubelet.ServiceAccount
	// maxAge is how old a /pods response read for another component may be.
	maxAge time.Duration
	client *kubelet.SharedClient
	now    func() time.Time
}

func newPodScraper(cfg *Config, sa kubelet.ServiceAccount) *podScraper {
	return &podScraper{cfg: cfg, sa: sa, maxAge: cfg.CollectionInterval / 2, now: time.Now}
}

func (s *podScraper) start(context.Context, component.Host) error {
	client, err := kubelet.AcquireShared(s.cfg.ClientConfig, s.sa, s.cfg.Timeout)
	if err != nil {
		return fmt.Errorf("cannot create the kubelet client: %w", err)
	}
	s.client = client
	return nil
}

func (s *podScraper) shutdown(context.Context) error {
	s.client.Release()
	return nil
}

func (s *podScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.client == nil {
		return pmetric.NewMetrics(), errors.New("the kubelet client is not started")
	}
	body, err := s.client.Get(ctx, kubelet.PodsPath, s.maxAge)
	if err != nil {
		return pmetric.NewMetrics(), err
	}
	var list corev1.PodList
	if err := json.Unmarshal(body, &list); err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("cannot decode the kubelet pod list: %w", err)
	}
	return podMetrics(list.Items, s.now(), s.cfg.PodExpirationDuration), nil
}
