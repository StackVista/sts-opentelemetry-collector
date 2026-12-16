// Package kubelettest provides a TLS test kubelet and its service account files.
package kubelettest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/stackvista/sts-opentelemetry-collector/common/kubelet"
)

const Token = "test-token"

// Server serves its body on one path, to requests bearing its token unless
// the token is empty.
type Server struct {
	*httptest.Server
	mu       sync.Mutex
	body     string
	token    string
	requests atomic.Int64
	closed   atomic.Int64
}

func NewServer(t *testing.T, path, body, token string) *Server {
	t.Helper()
	s := &Server{body: body, token: token}
	s.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.Add(1)
		s.mu.Lock()
		body, token := s.body, s.token
		s.mu.Unlock()
		switch {
		case r.URL.Path != "/"+path:
			http.NotFound(w, r)
		case token != "" && r.Header.Get("Authorization") != "Bearer "+token:
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
		default:
			_, _ = w.Write([]byte(body))
		}
	}))
	s.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			s.closed.Add(1)
		}
	}
	s.StartTLS()
	t.Cleanup(s.Close)
	return s
}

func (s *Server) SetBody(body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.body = body
}

func (s *Server) SetToken(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.token = token
}

func (s *Server) Requests() int64 { return s.requests.Load() }

// ClosedConnections counts the connections closed, by either side.
func (s *Server) ClosedConnections() int64 { return s.closed.Load() }

// ServiceAccount writes Token and the server's CA as the kubelet mounts them.
func ServiceAccount(t *testing.T, srv *httptest.Server) kubelet.ServiceAccount {
	t.Helper()
	dir := t.TempDir()
	sa := kubelet.ServiceAccount{TokenFile: filepath.Join(dir, "token"), CAFile: filepath.Join(dir, "ca.crt")}
	require.NoError(t, os.WriteFile(sa.TokenFile, []byte(Token+"\n"), 0o600))
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	require.NoError(t, os.WriteFile(sa.CAFile, ca, 0o600))
	return sa
}

// OtherCA writes a CA that did not sign the test server's certificate.
func OtherCA(t *testing.T) string {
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
