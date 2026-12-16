package k8simageidprocessor

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

const (
	attrContainerImageID = "container.image.id"
	attrContainerName    = "k8s.container.name"
	attrPodUID           = "k8s.pod.uid"
	attrPodName          = "k8s.pod.name"
	attrNamespace        = "k8s.namespace.name"
	// See https://github.com/kubernetes/kubernetes/issues/95968.
	dockerImageIDPrefix = "docker-pullable://"
	waitRetryInterval   = time.Second
)

type imageIDProcessor struct {
	cfg    *Config
	sa     kubelet.ServiceAccount
	logger *zap.Logger
	// maxAge is how old a /pods response read for another component may be.
	maxAge time.Duration
	client *kubelet.SharedClient
	pods   *podStore
	cancel context.CancelFunc
	done   chan struct{}
}

func newImageIDProcessor(cfg *Config, sa kubelet.ServiceAccount, logger *zap.Logger) *imageIDProcessor {
	return &imageIDProcessor{
		cfg: cfg, sa: sa, logger: logger, maxAge: cfg.RefreshInterval / 2, pods: newPodStore(cfg.PodDeleteGracePeriod),
	}
}

func (p *imageIDProcessor) start(ctx context.Context, _ component.Host) error {
	client, err := kubelet.AcquireShared(p.cfg.ClientConfig, p.sa, p.cfg.Timeout, p.logger)
	if err != nil {
		return fmt.Errorf("cannot create the kubelet client: %w", err)
	}
	p.client = client
	if p.cfg.WaitForMetadata {
		if err := p.waitForPods(ctx); err != nil {
			p.client.Release()
			p.client = nil
			return err
		}
	}
	runCtx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	p.done = make(chan struct{})
	go p.run(runCtx, !p.cfg.WaitForMetadata)
	return nil
}

func (p *imageIDProcessor) waitForPods(ctx context.Context) error {
	waitCtx, cancel := context.WithTimeout(ctx, p.cfg.WaitForMetadataTimeout)
	defer cancel()
	retry := time.NewTicker(waitRetryInterval)
	defer retry.Stop()
	for {
		err := p.refresh(waitCtx)
		if err == nil {
			return nil
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("timed out waiting for the kubelet Pod list: %w", err)
		case <-retry.C:
		}
	}
}

func (p *imageIDProcessor) run(ctx context.Context, refreshNow bool) {
	defer close(p.done)
	if refreshNow {
		_ = p.refresh(ctx)
	}
	ticker := time.NewTicker(p.cfg.RefreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = p.refresh(ctx)
		}
	}
}

// refresh keeps the previous Pods when the fetch fails, so a kubelet outage
// does not start their delete grace period.
func (p *imageIDProcessor) refresh(ctx context.Context) error {
	reqCtx, cancel := context.WithTimeout(ctx, p.cfg.Timeout)
	defer cancel()
	pods, err := p.fetchPods(reqCtx)
	if err != nil {
		if ctx.Err() == nil {
			p.logger.Warn("Cannot read the kubelet Pod list; new containers get no container.image.id", zap.Error(err))
		}
		return err
	}
	p.pods.replace(pods)
	return nil
}

func (p *imageIDProcessor) fetchPods(ctx context.Context) ([]kubeletPod, error) {
	var list podList
	err := p.client.Get(ctx, kubelet.PodsPath, p.maxAge, func(body []byte) error {
		if err := json.Unmarshal(body, &list); err != nil {
			return fmt.Errorf("cannot decode the kubelet pod list: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (p *imageIDProcessor) shutdown(context.Context) error {
	if p.cancel != nil {
		p.cancel()
		<-p.done
		p.cancel = nil
	}
	p.client.Release()
	p.client = nil
	p.pods.close()
	return nil
}

func (p *imageIDProcessor) processMetrics(_ context.Context, md pmetric.Metrics) (pmetric.Metrics, error) {
	rms := md.ResourceMetrics()
	for i := range rms.Len() {
		attrs := rms.At(i).Resource().Attributes()
		if _, ok := attrs.Get(attrContainerImageID); ok {
			continue
		}
		container, ok := attrs.Get(attrContainerName)
		if !ok || container.Str() == "" {
			continue
		}
		var uid, namespace, name string
		if v, ok := attrs.Get(attrPodUID); ok {
			uid = v.Str()
		}
		if v, ok := attrs.Get(attrNamespace); ok {
			namespace = v.Str()
		}
		if v, ok := attrs.Get(attrPodName); ok {
			name = v.Str()
		}
		if imageID := p.pods.imageID(uid, namespace, name, container.Str()); imageID != "" {
			attrs.PutStr(attrContainerImageID, imageID)
		}
	}
	return md, nil
}

type podEntry struct {
	key     string
	images  map[string]string
	deleted bool
}

// podStore keeps Pods that left the kubelet's list for a grace period, as
// k8sattributes does, so the last collection of a removed container keeps its
// image ID.
type podStore struct {
	mu     sync.RWMutex
	grace  time.Duration
	byUID  map[string]*podEntry
	byName map[string]string
	timers map[string]*time.Timer
}

func newPodStore(grace time.Duration) *podStore {
	return &podStore{
		grace:  grace,
		byUID:  map[string]*podEntry{},
		byName: map[string]string{},
		timers: map[string]*time.Timer{},
	}
}

func podKey(namespace, name string) string { return namespace + "/" + name }

func (s *podStore) replace(pods []kubeletPod) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := make(map[string]struct{}, len(pods))
	for i := range pods {
		if uid := pods[i].Metadata.UID; uid != "" {
			seen[uid] = struct{}{}
			s.upsertLocked(&pods[i])
		}
	}
	for uid, entry := range s.byUID {
		if _, ok := seen[uid]; !ok && !entry.deleted {
			s.deleteLocked(uid)
		}
	}
}

func (s *podStore) upsertLocked(pod *kubeletPod) {
	images := map[string]string{}
	for _, statuses := range [][]containerStatus{
		pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses, pod.Status.EphemeralContainerStatuses,
	} {
		for _, c := range statuses {
			if c.ImageID != "" {
				images[c.Name] = strings.TrimPrefix(c.ImageID, dockerImageIDPrefix)
			}
		}
	}
	uid := pod.Metadata.UID
	key := podKey(pod.Metadata.Namespace, pod.Metadata.Name)
	s.byUID[uid] = &podEntry{key: key, images: images}
	s.byName[key] = uid
	if t, ok := s.timers[uid]; ok {
		t.Stop()
		delete(s.timers, uid)
	}
}

func (s *podStore) deleteLocked(uid string) {
	s.byUID[uid].deleted = true
	if s.grace == 0 {
		s.removeLocked(uid)
		return
	}
	if _, ok := s.timers[uid]; !ok {
		s.timers[uid] = time.AfterFunc(s.grace, func() { s.remove(uid) })
	}
}

func (s *podStore) remove(uid string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.timers, uid)
	if entry, ok := s.byUID[uid]; ok && entry.deleted {
		s.removeLocked(uid)
	}
}

func (s *podStore) removeLocked(uid string) {
	entry := s.byUID[uid]
	delete(s.byUID, uid)
	if s.byName[entry.key] == uid {
		delete(s.byName, entry.key)
	}
}

func (s *podStore) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for uid, t := range s.timers {
		t.Stop()
		delete(s.timers, uid)
	}
}

func (s *podStore) imageID(uid, namespace, name, container string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	byName := false
	if uid == "" && namespace != "" && name != "" {
		uid, byName = s.byName[podKey(namespace, name)], true
	}
	entry, ok := s.byUID[uid]
	// A deleted Pod's name may already belong to its replacement, such as a
	// StatefulSet Pod recreated under the same name.
	if !ok || (byName && entry.deleted) {
		return ""
	}
	return entry.images[container]
}
