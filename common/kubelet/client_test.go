package kubelet_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet/kubelettest"
)

const missingFile = "/nonexistent"

func clientConfig(endpoint string) kubelet.ClientConfig {
	cfg := kubelet.NewDefaultClientConfig()
	cfg.Endpoint = endpoint
	return cfg
}

func TestClientServiceAccount(t *testing.T) {
	srv := kubelettest.NewServer(t, kubelet.PodsPath, `{"items":[]}`, kubelettest.Token)
	client, err := kubelet.NewClient(clientConfig(srv.URL), kubelettest.ServiceAccount(t, srv.Server))
	require.NoError(t, err)
	body, err := client.Get(context.Background(), kubelet.PodsPath)
	require.NoError(t, err)
	assert.JSONEq(t, `{"items":[]}`, string(body))
}

func TestClientRereadsTheToken(t *testing.T) {
	srv := kubelettest.NewServer(t, kubelet.PodsPath, `{}`, kubelettest.Token)
	sa := kubelettest.ServiceAccount(t, srv.Server)
	client, err := kubelet.NewClient(clientConfig(srv.URL), sa)
	require.NoError(t, err)
	srv.SetToken("rotated")
	_, err = client.Get(context.Background(), kubelet.PodsPath)
	require.ErrorContains(t, err, "401 Unauthorized")
	require.NoError(t, os.WriteFile(sa.TokenFile, []byte("rotated\n"), 0o600))
	_, err = client.Get(context.Background(), kubelet.PodsPath)
	require.NoError(t, err)
}

func TestClientVerifiesTheKubelet(t *testing.T) {
	srv := kubelettest.NewServer(t, kubelet.PodsPath, `{}`, kubelettest.Token)
	sa := kubelettest.ServiceAccount(t, srv.Server)
	sa.CAFile = kubelettest.OtherCA(t)

	client, err := kubelet.NewClient(clientConfig(srv.URL), sa)
	require.NoError(t, err)
	_, err = client.Get(context.Background(), kubelet.PodsPath)
	require.ErrorContains(t, err, "certificate")

	cfg := clientConfig(srv.URL)
	cfg.InsecureSkipVerify = true
	client, err = kubelet.NewClient(cfg, sa)
	require.NoError(t, err)
	_, err = client.Get(context.Background(), kubelet.PodsPath)
	require.NoError(t, err)

	cfg = clientConfig(srv.URL)
	cfg.CAFile = kubelettest.ServiceAccount(t, srv.Server).CAFile
	client, err = kubelet.NewClient(cfg, sa)
	require.NoError(t, err)
	_, err = client.Get(context.Background(), kubelet.PodsPath)
	require.NoError(t, err, "ca_file replaces the service account CA")
}

func TestClientWithoutAuth(t *testing.T) {
	srv := kubelettest.NewServer(t, kubelet.PodsPath, `{}`, kubelettest.Token)
	cfg := clientConfig(srv.URL)
	cfg.AuthType = kubelet.AuthTypeNone
	cfg.InsecureSkipVerify = true
	client, err := kubelet.NewClient(cfg, kubelet.ServiceAccount{TokenFile: missingFile, CAFile: missingFile})
	require.NoError(t, err)
	_, err = client.Get(context.Background(), kubelet.PodsPath)
	require.ErrorContains(t, err, "401 Unauthorized")
	require.ErrorContains(t, err, "the service account needs nodes/proxy, or nodes/pods with fine-grained kubelet authorization")
}

func TestClientCloseIdleConnectionsWithServiceAccount(t *testing.T) {
	srv := kubelettest.NewServer(t, kubelet.PodsPath, `{}`, kubelettest.Token)
	client, err := kubelet.NewClient(clientConfig(srv.URL), kubelettest.ServiceAccount(t, srv.Server))
	require.NoError(t, err)
	_, err = client.Get(context.Background(), kubelet.PodsPath)
	require.NoError(t, err)
	assert.Zero(t, srv.ClosedConnections(), "the connection is kept alive")
	client.CloseIdleConnections()
	require.Eventually(t, func() bool { return srv.ClosedConnections() == 1 }, testTimeout, time.Millisecond)
}

func TestClientPermissionHint(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/stats/summary", "/pods":
			http.Error(w, "Forbidden (user=system:serviceaccount:obs:node-collector, verb=get, resource=nodes)", http.StatusForbidden)
		default:
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(srv.Close)
	cfg := clientConfig(srv.URL)
	cfg.AuthType = kubelet.AuthTypeNone
	client, err := kubelet.NewClient(cfg, kubelet.ServiceAccount{})
	require.NoError(t, err)

	_, err = client.Get(context.Background(), kubelet.SummaryPath)
	require.ErrorContains(t, err, "403 Forbidden")
	require.ErrorContains(t, err, "verb=get")
	require.ErrorContains(t, err, "the service account needs nodes/stats")

	_, err = client.Get(context.Background(), kubelet.PodsPath)
	require.ErrorContains(t, err, "nodes/pods with fine-grained kubelet authorization")

	_, err = client.Get(context.Background(), "configz")
	require.ErrorContains(t, err, "503 Service Unavailable")
	assert.NotContains(t, err.Error(), "the service account needs")
}

func TestClientMissingServiceAccount(t *testing.T) {
	srv := kubelettest.NewServer(t, kubelet.PodsPath, `{}`, kubelettest.Token)
	sa := kubelettest.ServiceAccount(t, srv.Server)
	_, err := kubelet.NewClient(clientConfig(srv.URL), kubelet.ServiceAccount{TokenFile: missingFile, CAFile: sa.CAFile})
	require.ErrorContains(t, err, "service account token")
	_, err = kubelet.NewClient(clientConfig(srv.URL), kubelet.ServiceAccount{TokenFile: sa.TokenFile, CAFile: missingFile})
	require.ErrorContains(t, err, "ca_file")
}

func TestKubeletEndpoint(t *testing.T) {
	t.Setenv(kubelet.NodeIPEnv, "")
	_, err := kubelet.KubeletEndpoint("")
	require.ErrorContains(t, err, kubelet.NodeIPEnv)

	t.Setenv(kubelet.NodeIPEnv, "10.0.0.11")
	endpoint, err := kubelet.KubeletEndpoint("")
	require.NoError(t, err)
	assert.Equal(t, "https://10.0.0.11:10250", endpoint)

	t.Setenv(kubelet.NodeIPEnv, "fd00::11")
	endpoint, err = kubelet.KubeletEndpoint("")
	require.NoError(t, err)
	assert.Equal(t, "https://[fd00::11]:10250", endpoint)

	endpoint, err = kubelet.KubeletEndpoint("node-1:10250")
	require.NoError(t, err)
	assert.Equal(t, "https://node-1:10250", endpoint)

	endpoint, err = kubelet.KubeletEndpoint("http://node-1:10255")
	require.NoError(t, err)
	assert.Equal(t, "http://node-1:10255", endpoint)
}

func TestConfigValidate(t *testing.T) {
	cfg := kubelet.NewDefaultClientConfig()
	require.NoError(t, cfg.Validate())
	cfg.Endpoint = "10.0.0.11:10250"
	require.NoError(t, cfg.Validate())

	for name, mutate := range map[string]func(*kubelet.ClientConfig){
		"unknown auth type":            func(c *kubelet.ClientConfig) { c.AuthType = "tls" },
		"endpoint with another scheme": func(c *kubelet.ClientConfig) { c.Endpoint = "ftp://node:10250" },
		"endpoint without a host":      func(c *kubelet.ClientConfig) { c.Endpoint = "https://" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := kubelet.NewDefaultClientConfig()
			mutate(&cfg)
			assert.Error(t, cfg.Validate())
		})
	}
}
