package kubelet

import (
	"testing"
	"time"
)

func KubeletEndpoint(endpoint string) (string, error) { return kubeletEndpoint(endpoint) }

const NodeIPEnv = nodeIPEnv

func SharedEntries() int {
	registryMu.Lock()
	defer registryMu.Unlock()
	return len(registry)
}

func SetFallbackTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	registryMu.Lock()
	defer registryMu.Unlock()
	old := fallbackTimeout
	fallbackTimeout = d
	t.Cleanup(func() {
		registryMu.Lock()
		defer registryMu.Unlock()
		fallbackTimeout = old
	})
}
