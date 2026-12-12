package kubeletsummaryreceiver //nolint:testpackage // Injects the service account files.

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testToken   = "test-token"
	missingFile = "/nonexistent"
)

// kubeletServer serves body on /stats/summary, to requests with token unless it is empty.
func kubeletServer(t *testing.T, body, token string) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path != "/stats/summary":
			http.NotFound(w, r)
		case token != "" && r.Header.Get("Authorization") != "Bearer "+token:
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
		default:
			_, _ = w.Write([]byte(body))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// serviceAccount writes the token and the server's CA as the kubelet mounts them.
func serviceAccount(t *testing.T, srv *httptest.Server) serviceAccountFiles {
	t.Helper()
	dir := t.TempDir()
	sa := serviceAccountFiles{token: filepath.Join(dir, "token"), ca: filepath.Join(dir, "ca.crt")}
	require.NoError(t, os.WriteFile(sa.token, []byte(testToken+"\n"), 0o600))
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	require.NoError(t, os.WriteFile(sa.ca, ca, 0o600))
	return sa
}

// otherCA writes a CA that did not sign the test server's certificate.
func otherCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "other-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "ca.crt")
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	return path
}

func clientConfig(endpoint string) *Config {
	cfg, _ := createDefaultConfig().(*Config)
	cfg.Endpoint = endpoint
	return cfg
}

func TestClientServiceAccount(t *testing.T) {
	srv := kubeletServer(t, `{"node":{"nodeName":"node-1"}}`, testToken)
	client, err := newKubeletClient(clientConfig(srv.URL), serviceAccount(t, srv))
	require.NoError(t, err)
	body, err := client.summary(context.Background())
	require.NoError(t, err)
	assert.JSONEq(t, `{"node":{"nodeName":"node-1"}}`, string(body))
}

func TestClientVerifiesTheKubelet(t *testing.T) {
	srv := kubeletServer(t, `{}`, testToken)
	sa := serviceAccount(t, srv)
	sa.ca = otherCA(t)

	client, err := newKubeletClient(clientConfig(srv.URL), sa)
	require.NoError(t, err)
	_, err = client.summary(context.Background())
	require.ErrorContains(t, err, "certificate")

	cfg := clientConfig(srv.URL)
	cfg.InsecureSkipVerify = true
	client, err = newKubeletClient(cfg, sa)
	require.NoError(t, err)
	_, err = client.summary(context.Background())
	require.NoError(t, err)

	cfg = clientConfig(srv.URL)
	cfg.CAFile = serviceAccount(t, srv).ca
	client, err = newKubeletClient(cfg, sa)
	require.NoError(t, err)
	_, err = client.summary(context.Background())
	require.NoError(t, err, "ca_file replaces the service account CA")
}

func TestClientWithoutAuth(t *testing.T) {
	srv := kubeletServer(t, `{}`, testToken)
	cfg := clientConfig(srv.URL)
	cfg.AuthType = authTypeNone
	cfg.InsecureSkipVerify = true
	client, err := newKubeletClient(cfg, serviceAccountFiles{token: missingFile, ca: missingFile})
	require.NoError(t, err)
	_, err = client.summary(context.Background())
	require.ErrorContains(t, err, "401 Unauthorized")
}

func TestClientMissingServiceAccount(t *testing.T) {
	srv := kubeletServer(t, `{}`, testToken)
	sa := serviceAccount(t, srv)
	_, err := newKubeletClient(clientConfig(srv.URL), serviceAccountFiles{token: missingFile, ca: sa.ca})
	require.ErrorContains(t, err, "service account token")
	_, err = newKubeletClient(clientConfig(srv.URL), serviceAccountFiles{token: sa.token, ca: missingFile})
	require.ErrorContains(t, err, "ca_file")
}

func TestKubeletEndpoint(t *testing.T) {
	t.Setenv(nodeIPEnv, "")
	_, err := kubeletEndpoint("")
	require.ErrorContains(t, err, nodeIPEnv)

	t.Setenv(nodeIPEnv, "10.0.0.11")
	endpoint, err := kubeletEndpoint("")
	require.NoError(t, err)
	assert.Equal(t, "https://10.0.0.11:10250", endpoint)

	t.Setenv(nodeIPEnv, "fd00::11")
	endpoint, err = kubeletEndpoint("")
	require.NoError(t, err)
	assert.Equal(t, "https://[fd00::11]:10250", endpoint)

	endpoint, err = kubeletEndpoint("node-1:10250")
	require.NoError(t, err)
	assert.Equal(t, "https://node-1:10250", endpoint)

	endpoint, err = kubeletEndpoint("http://node-1:10255")
	require.NoError(t, err)
	assert.Equal(t, "http://node-1:10255", endpoint)
}
