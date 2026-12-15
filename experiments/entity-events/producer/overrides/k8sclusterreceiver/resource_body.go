// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package k8sclusterreceiver

import (
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver/internal/pod"
	corev1 "k8s.io/api/core/v1"
)

func (rw *resourceWatcher) transformObject(object any) (any, error) {
	if p, ok := object.(*corev1.Pod); ok && rw.config.EmitPodResourceBody {
		return pod.TransformResource(p), nil
	}
	return transformObject(object)
}
