package k8simageidprocessor //nolint:testpackage // Injects the service account files.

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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testToken   = "test-token"
	missingFile = "/nonexistent"
)

// tlsKubelet serves body on /pods to requests bearing token.
func tlsKubelet(t *testing.T, body string, token *atomic.Pointer[string]) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path != "/pods":
			http.NotFound(w, r)
		case r.Header.Get("Authorization") != "Bearer "+*token.Load():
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

const onePod = `{"items":[{"metadata":{"name":"web-0","namespace":"shop","uid":"uid-web"},` +
	`"status":{"containerStatuses":[{"name":"app","imageID":"sha256:app"}]}}]}`

func TestClientServiceAccount(t *testing.T) {
	var token atomic.Pointer[string]
	token.Store(new(testToken))
	srv := tlsKubelet(t, onePod, &token)
	client, err := newKubeletClient(clientConfig(srv.URL), serviceAccount(t, srv))
	require.NoError(t, err)
	got, err := client.pods(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "uid-web", got[0].Metadata.UID)
	assert.Equal(t, []containerStatus{{Name: "app", ImageID: "sha256:app"}}, got[0].Status.ContainerStatuses)
}

func TestClientRereadsTheToken(t *testing.T) {
	var token atomic.Pointer[string]
	token.Store(new(testToken))
	srv := tlsKubelet(t, onePod, &token)
	sa := serviceAccount(t, srv)
	client, err := newKubeletClient(clientConfig(srv.URL), sa)
	require.NoError(t, err)
	token.Store(new("rotated"))
	_, err = client.pods(context.Background())
	require.ErrorContains(t, err, "401 Unauthorized")
	require.NoError(t, os.WriteFile(sa.token, []byte("rotated\n"), 0o600))
	_, err = client.pods(context.Background())
	require.NoError(t, err)
}

func TestClientVerifiesTheKubelet(t *testing.T) {
	var token atomic.Pointer[string]
	token.Store(new(testToken))
	srv := tlsKubelet(t, `{}`, &token)
	sa := serviceAccount(t, srv)
	sa.ca = otherCA(t)

	client, err := newKubeletClient(clientConfig(srv.URL), sa)
	require.NoError(t, err)
	_, err = client.pods(context.Background())
	require.ErrorContains(t, err, "certificate")

	cfg := clientConfig(srv.URL)
	cfg.InsecureSkipVerify = true
	client, err = newKubeletClient(cfg, sa)
	require.NoError(t, err)
	_, err = client.pods(context.Background())
	require.NoError(t, err)

	cfg = clientConfig(srv.URL)
	cfg.CAFile = serviceAccount(t, srv).ca
	client, err = newKubeletClient(cfg, sa)
	require.NoError(t, err)
	_, err = client.pods(context.Background())
	require.NoError(t, err, "ca_file replaces the service account CA")
}

func TestClientWithoutAuth(t *testing.T) {
	var token atomic.Pointer[string]
	token.Store(new(testToken))
	srv := tlsKubelet(t, `{}`, &token)
	cfg := clientConfig(srv.URL)
	cfg.AuthType = authTypeNone
	cfg.InsecureSkipVerify = true
	client, err := newKubeletClient(cfg, serviceAccountFiles{token: missingFile, ca: missingFile})
	require.NoError(t, err)
	_, err = client.pods(context.Background())
	require.ErrorContains(t, err, "401 Unauthorized")
	require.ErrorContains(t, err, "nodes/pods with fine-grained kubelet authorization")
}

func TestClientMissingServiceAccount(t *testing.T) {
	var token atomic.Pointer[string]
	token.Store(new(testToken))
	srv := tlsKubelet(t, `{}`, &token)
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
