package k8simageidprocessor

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pmetric"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

const (
	attrContainerImageID = "container.image.id"
	attrContainerName    = "k8s.container.name"
	attrPodUID           = "k8s.pod.uid"
	attrPodName          = "k8s.pod.name"
	attrNamespace        = "k8s.namespace.name"
	// See https://github.com/kubernetes/kubernetes/issues/95968.
	dockerImageIDPrefix = "docker-pullable://"
)

type imageIDProcessor struct {
	cfg       *Config
	newClient func(*Config) (kubernetes.Interface, error)
	pods      *podStore
	factory   informers.SharedInformerFactory
	stop      chan struct{}
}

func newImageIDProcessor(cfg *Config, newClient func(*Config) (kubernetes.Interface, error)) *imageIDProcessor {
	return &imageIDProcessor{cfg: cfg, newClient: newClient, pods: newPodStore(cfg.PodDeleteGracePeriod)}
}

func (p *imageIDProcessor) start(ctx context.Context, _ component.Host) error {
	client, err := p.newClient(p.cfg)
	if err != nil {
		return err
	}
	p.factory = informers.NewSharedInformerFactoryWithOptions(client, 0,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", p.cfg.NodeName).String()
		}))
	informer := p.factory.Core().V1().Pods().Informer()
	if err := informer.SetTransform(trimPod); err != nil {
		return err
	}
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    p.pods.upsert,
		UpdateFunc: func(_, obj any) { p.pods.upsert(obj) },
		DeleteFunc: p.pods.delete,
	}); err != nil {
		return err
	}
	p.stop = make(chan struct{})
	p.factory.Start(p.stop)
	if !p.cfg.WaitForMetadata {
		return nil
	}
	waitCtx, cancel := context.WithTimeout(ctx, p.cfg.WaitForMetadataTimeout)
	defer cancel()
	if !cache.WaitForCacheSync(waitCtx.Done(), informer.HasSynced) {
		return errors.New("timed out waiting for the Pod cache to sync")
	}
	return nil
}

func (p *imageIDProcessor) shutdown(context.Context) error {
	if p.stop != nil {
		close(p.stop)
		p.factory.Shutdown()
		p.stop = nil
	}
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
		if imageID := p.pods.imageID(types.UID(uid), namespace, name, container.Str()); imageID != "" {
			attrs.PutStr(attrContainerImageID, imageID)
		}
	}
	return md, nil
}

// trimPod keeps only what the processor reads, to bound the informer cache.
func trimPod(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	trim := func(statuses []corev1.ContainerStatus) []corev1.ContainerStatus {
		out := make([]corev1.ContainerStatus, 0, len(statuses))
		for _, s := range statuses {
			out = append(out, corev1.ContainerStatus{Name: s.Name, ImageID: s.ImageID})
		}
		return out
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: pod.Name, Namespace: pod.Namespace, UID: pod.UID, ResourceVersion: pod.ResourceVersion,
		},
		Status: corev1.PodStatus{
			ContainerStatuses:          trim(pod.Status.ContainerStatuses),
			InitContainerStatuses:      trim(pod.Status.InitContainerStatuses),
			EphemeralContainerStatuses: trim(pod.Status.EphemeralContainerStatuses),
		},
	}, nil
}

type podEntry struct {
	key     string
	images  map[string]string
	deleted bool
}

// podStore keeps deleted Pods for a grace period, as k8sattributes does, so
// the last collection of a removed container keeps its image ID.
type podStore struct {
	mu     sync.RWMutex
	grace  time.Duration
	byUID  map[types.UID]*podEntry
	byName map[string]types.UID
	timers map[types.UID]*time.Timer
}

func newPodStore(grace time.Duration) *podStore {
	return &podStore{
		grace:  grace,
		byUID:  map[types.UID]*podEntry{},
		byName: map[string]types.UID{},
		timers: map[types.UID]*time.Timer{},
	}
}

func podKey(namespace, name string) string { return namespace + "/" + name }

func (s *podStore) upsert(obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	images := map[string]string{}
	for _, statuses := range [][]corev1.ContainerStatus{
		pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses, pod.Status.EphemeralContainerStatuses,
	} {
		for _, c := range statuses {
			if c.ImageID != "" {
				images[c.Name] = strings.TrimPrefix(c.ImageID, dockerImageIDPrefix)
			}
		}
	}
	key := podKey(pod.Namespace, pod.Name)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byUID[pod.UID] = &podEntry{key: key, images: images}
	s.byName[key] = pod.UID
	if t, ok := s.timers[pod.UID]; ok {
		t.Stop()
		delete(s.timers, pod.UID)
	}
}

func (s *podStore) delete(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.byUID[pod.UID]
	if !ok {
		return
	}
	entry.deleted = true
	if s.grace == 0 {
		s.removeLocked(pod.UID)
		return
	}
	if _, ok := s.timers[pod.UID]; !ok {
		uid := pod.UID
		s.timers[uid] = time.AfterFunc(s.grace, func() { s.remove(uid) })
	}
}

func (s *podStore) remove(uid types.UID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.timers, uid)
	if entry, ok := s.byUID[uid]; ok && entry.deleted {
		s.removeLocked(uid)
	}
}

func (s *podStore) removeLocked(uid types.UID) {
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

func (s *podStore) imageID(uid types.UID, namespace, name, container string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if uid == "" && namespace != "" && name != "" {
		uid = s.byName[podKey(namespace, name)]
	}
	entry, ok := s.byUID[uid]
	if !ok {
		return ""
	}
	return entry.images[container]
}
