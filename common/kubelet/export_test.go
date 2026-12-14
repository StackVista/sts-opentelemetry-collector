package kubelet

func KubeletEndpoint(endpoint string) (string, error) { return kubeletEndpoint(endpoint) }

const NodeIPEnv = nodeIPEnv

func SharedEntries() int {
	registryMu.Lock()
	defer registryMu.Unlock()
	return len(registry)
}
