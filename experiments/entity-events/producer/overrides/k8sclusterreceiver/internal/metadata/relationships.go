// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package metadata

import (
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	metadataPkg "github.com/open-telemetry/opentelemetry-collector-contrib/pkg/experimentalmetricmetadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver/internal/gvk"
)

// PopulateRelationships uses authoritative UIDs, never names as substitute IDs.
func PopulateRelationships(object metav1.Object, entities map[metadataPkg.ResourceID]*KubernetesMetadata, store *Store) {
	for _, entity := range entities {
		entity.Relationships = nil
		if entity.EntityType == "container" {
			if uid := entity.Metadata["k8s.pod.uid"]; uid != "" {
				entity.Relationships = append(entity.Relationships, relationship("part_of", "pod", uid))
			}
			continue
		}
		for _, owner := range object.GetOwnerReferences() {
			if owner.Kind != "" && owner.UID != "" {
				entity.Relationships = append(entity.Relationships,
					relationship("part_of", strings.ToLower(owner.Kind), string(owner.UID)))
			}
		}
		if uid := cachedUID(store, gvk.Namespace, object.GetNamespace()); uid != "" {
			entity.Relationships = append(entity.Relationships, relationship("part_of", "namespace", uid))
		}
		if entity.EntityType == "k8s.pod" {
			if uid := cachedUID(store, gvk.Node, entity.Metadata["k8s.node.name"]); uid != "" {
				entity.Relationships = append(entity.Relationships, relationship("scheduled_on", "node", uid))
			}
		}
	}
}

func relationship(kind, targetKind, uid string) metadataPkg.EntityRelationship {
	return metadataPkg.EntityRelationship{
		Type:       kind,
		EntityType: "k8s." + targetKind,
		ID:         map[string]string{"k8s." + targetKind + ".uid": uid},
	}
}

func cachedUID(store *Store, kind schema.GroupVersionKind, name string) string {
	if store == nil || name == "" {
		return ""
	}
	for _, cache := range store.Get(kind) {
		value, found, err := cache.GetByKey(name)
		if err != nil || !found {
			continue
		}
		if object, ok := value.(metav1.Object); ok {
			return string(object.GetUID())
		}
	}
	return ""
}
