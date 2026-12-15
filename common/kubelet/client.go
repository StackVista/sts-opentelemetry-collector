package kubelet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
)

const (
	PodsPath    = "pods"
	SummaryPath = "stats/summary"

	nodeIPEnv         = "KUBE_NODE_IP"
	kubeletSecurePort = "10250"
	serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount/"
	maxBodyBytes      = 64 << 20
	errorSnippetBytes = 512
)

// ServiceAccount is where the pod's service account token and CA are mounted.
type ServiceAccount struct {
	TokenFile, CAFile string
}

func DefaultServiceAccount() ServiceAccount {
	return ServiceAccount{TokenFile: serviceAccountDir + "token", CAFile: serviceAccountDir + "ca.crt"}
}

// Client reads kubelet API paths.
type Client struct {
	baseURL string
	http    *http.Client
}

// connection is a ClientConfig with its defaults resolved. It keys the shared
// clients, so it holds everything that changes what a request returns.
type connection struct {
	baseURL            string
	authType           string
	caFile             string
	tokenFile          string
	insecureSkipVerify bool
}

// NewClient checks that the CA and token files are readable. The token is
// re-read on every request, so rotated projected tokens keep working.
func NewClient(cfg ClientConfig, sa ServiceAccount) (*Client, error) {
	conn, err := resolve(cfg, sa)
	if err != nil {
		return nil, err
	}
	return newClient(conn)
}

func resolve(cfg ClientConfig, sa ServiceAccount) (connection, error) {
	baseURL, err := kubeletEndpoint(cfg.Endpoint)
	if err != nil {
		return connection{}, err
	}
	if _, err := url.JoinPath(baseURL, PodsPath); err != nil {
		return connection{}, fmt.Errorf("invalid endpoint %q: %w", baseURL, err)
	}
	conn := connection{
		baseURL:            baseURL,
		authType:           cfg.AuthType,
		caFile:             cfg.CAFile,
		insecureSkipVerify: cfg.InsecureSkipVerify,
	}
	if cfg.AuthType == AuthTypeServiceAccount {
		conn.tokenFile = sa.TokenFile
		if conn.caFile == "" {
			conn.caFile = sa.CAFile
		}
	}
	return conn, nil
}

func newClient(conn connection) (*Client, error) {
	// #nosec G402 -- opt-in, as for kubeletstats: kubelet serving certificates are often self-signed.
	tlsConfig := &tls.Config{InsecureSkipVerify: conn.insecureSkipVerify, MinVersion: tls.VersionTLS12}
	if conn.caFile != "" {
		pool, err := certPool(conn.caFile)
		if err != nil {
			return nil, err
		}
		tlsConfig.RootCAs = pool
	}
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("unexpected default HTTP transport")
	}
	tr := base.Clone()
	tr.TLSClientConfig = tlsConfig

	var rt http.RoundTripper = tr
	if conn.tokenFile != "" {
		if _, err := readToken(conn.tokenFile); err != nil {
			return nil, err
		}
		rt = &bearerFile{path: conn.tokenFile, next: tr}
	}
	return &Client{baseURL: conn.baseURL, http: &http.Client{Transport: rt}}, nil
}

// Get returns the body of a successful GET of path, such as PodsPath.
func (c *Client) Get(ctx context.Context, path string) ([]byte, error) {
	u, err := url.JoinPath(c.baseURL, path)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, errorSnippetBytes))
		err := fmt.Errorf("kubelet GET %s: %s: %q", u, resp.Status, string(b))
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			err = fmt.Errorf("%w; the service account needs %s", err, permission(path))
		}
		return nil, err
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return nil, fmt.Errorf("cannot read the kubelet response: %w", err)
	}
	return body, nil
}

// CloseIdleConnections closes the kept-alive kubelet connections; the client
// stays usable.
func (c *Client) CloseIdleConnections() { c.http.CloseIdleConnections() }

// permission is the kubelet authorizer's mapping of a path to a nodes subresource.
func permission(path string) string {
	path = strings.TrimPrefix(path, "/")
	switch {
	case path == PodsPath:
		return "nodes/proxy, or nodes/pods with fine-grained kubelet authorization"
	case path == "stats" || strings.HasPrefix(path, "stats/"):
		return "nodes/stats"
	default:
		return "nodes/proxy"
	}
}

type bearerFile struct {
	path string
	next http.RoundTripper
}

func (b *bearerFile) RoundTrip(req *http.Request) (*http.Response, error) {
	token, err := readToken(b.path)
	if err != nil {
		return nil, err
	}
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+token)
	return b.next.RoundTrip(req)
}

// CloseIdleConnections is what http.Client.CloseIdleConnections looks for.
func (b *bearerFile) CloseIdleConnections() {
	if c, ok := b.next.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

func readToken(path string) (string, error) {
	token, err := os.ReadFile(path) // #nosec G304 -- the service account token path.
	if err != nil {
		return "", fmt.Errorf("cannot read the service account token: %w", err)
	}
	return strings.TrimSpace(string(token)), nil
}

func kubeletEndpoint(endpoint string) (string, error) {
	if endpoint != "" {
		return withScheme(endpoint), nil
	}
	ip := os.Getenv(nodeIPEnv)
	if ip == "" {
		return "", fmt.Errorf("endpoint is not set and %s is empty", nodeIPEnv)
	}
	return "https://" + net.JoinHostPort(ip, kubeletSecurePort), nil
}

func certPool(caFile string) (*x509.CertPool, error) {
	pool, err := x509.SystemCertPool()
	if err != nil {
		pool = x509.NewCertPool()
	}
	pem, err := os.ReadFile(caFile) // #nosec G304 -- operator-configured CA path.
	if err != nil {
		return nil, fmt.Errorf("cannot read ca_file: %w", err)
	}
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("ca_file %s holds no PEM certificates", caFile)
	}
	return pool, nil
}
