package kubeletsummaryreceiver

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

	"k8s.io/client-go/transport"
)

const (
	nodeIPEnv          = "KUBE_NODE_IP"
	kubeletSecurePort  = "10250"
	serviceAccountDir  = "/var/run/secrets/kubernetes.io/serviceaccount/"
	summaryPath        = "stats/summary"
	maxSummaryBodySz   = 64 << 20
	errorBodySnippetSz = 512
)

type serviceAccountFiles struct {
	token, ca string
}

func defaultServiceAccountFiles() serviceAccountFiles {
	return serviceAccountFiles{token: serviceAccountDir + "token", ca: serviceAccountDir + "ca.crt"}
}

// kubeletClient reads the kubelet's /stats/summary, authenticated as kubeletstats does.
type kubeletClient struct {
	summaryURL string
	http       *http.Client
}

func newKubeletClient(cfg *Config, sa serviceAccountFiles) (*kubeletClient, error) {
	endpoint, err := kubeletEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	summaryURL, err := url.JoinPath(endpoint, summaryPath)
	if err != nil {
		return nil, fmt.Errorf("invalid endpoint %q: %w", endpoint, err)
	}

	caFile := cfg.CAFile
	if caFile == "" && cfg.AuthType == authTypeServiceAccount {
		caFile = sa.ca
	}
	// #nosec G402 -- opt-in, as for kubeletstats: kubelet serving certificates are often self-signed.
	tlsConfig := &tls.Config{InsecureSkipVerify: cfg.InsecureSkipVerify, MinVersion: tls.VersionTLS12}
	if caFile != "" {
		if tlsConfig.RootCAs, err = certPool(caFile); err != nil {
			return nil, err
		}
	}
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("unexpected default HTTP transport")
	}
	tr := base.Clone()
	tr.TLSClientConfig = tlsConfig

	var rt http.RoundTripper = tr
	if cfg.AuthType == authTypeServiceAccount {
		token, err := os.ReadFile(sa.token)
		if err != nil {
			return nil, fmt.Errorf("cannot read the service account token: %w", err)
		}
		// Re-reads the file, so rotated projected tokens keep working.
		rt, err = transport.NewBearerAuthWithRefreshRoundTripper(strings.TrimSpace(string(token)), sa.token, tr)
		if err != nil {
			return nil, err
		}
	}
	return &kubeletClient{summaryURL: summaryURL, http: &http.Client{Transport: rt}}, nil
}

func (c *kubeletClient) summary(ctx context.Context) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.summaryURL, http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSummaryBodySz))
	if err != nil {
		return nil, fmt.Errorf("cannot read the kubelet response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("kubelet GET %s: %s: %q", c.summaryURL, resp.Status, snippet(body))
	}
	return body, nil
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

func withScheme(endpoint string) string {
	if strings.Contains(endpoint, "://") {
		return endpoint
	}
	return "https://" + endpoint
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

func snippet(body []byte) string {
	if len(body) > errorBodySnippetSz {
		return string(body[:errorBodySnippetSz])
	}
	return string(body)
}
