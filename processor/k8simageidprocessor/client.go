package k8simageidprocessor

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
)

// Copied from kubeletpodspecreceiver, which keeps it in its own module, but
// decodes only the fields this processor reads.

const (
	nodeIPEnv          = "KUBE_NODE_IP"
	kubeletSecurePort  = "10250"
	serviceAccountDir  = "/var/run/secrets/kubernetes.io/serviceaccount/"
	podsPath           = "pods"
	maxPodsBodyBytes   = 64 << 20
	errorBodySnippetSz = 512
)

type serviceAccountFiles struct {
	token, ca string
}

func defaultServiceAccountFiles() serviceAccountFiles {
	return serviceAccountFiles{token: serviceAccountDir + "token", ca: serviceAccountDir + "ca.crt"}
}

type podList struct {
	Items []kubeletPod `json:"items"`
}

type kubeletPod struct {
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
		UID       string `json:"uid"`
	} `json:"metadata"`
	Status struct {
		InitContainerStatuses      []containerStatus `json:"initContainerStatuses"`
		ContainerStatuses          []containerStatus `json:"containerStatuses"`
		EphemeralContainerStatuses []containerStatus `json:"ephemeralContainerStatuses"`
	} `json:"status"`
}

type containerStatus struct {
	Name    string `json:"name"`
	ImageID string `json:"imageID"`
}

// kubeletClient reads the kubelet's /pods, authenticated as kubeletstats does.
type kubeletClient struct {
	podsURL string
	http    *http.Client
}

func newKubeletClient(cfg *Config, sa serviceAccountFiles) (*kubeletClient, error) {
	endpoint, err := kubeletEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	podsURL, err := url.JoinPath(endpoint, podsPath)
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
		if _, err := readToken(sa.token); err != nil {
			return nil, err
		}
		rt = &bearerFile{path: sa.token, next: tr}
	}
	return &kubeletClient{podsURL: podsURL, http: &http.Client{Transport: rt}}, nil
}

func (c *kubeletClient) pods(ctx context.Context) ([]kubeletPod, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.podsURL, http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body := io.LimitReader(resp.Body, maxPodsBodyBytes)
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(body, errorBodySnippetSz))
		err := fmt.Errorf("kubelet GET %s: %s: %q", c.podsURL, resp.Status, string(b))
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			err = fmt.Errorf("%w; the service account needs nodes/proxy, "+
				"or nodes/pods with fine-grained kubelet authorization", err)
		}
		return nil, err
	}
	var list podList
	if err := json.NewDecoder(body).Decode(&list); err != nil {
		return nil, fmt.Errorf("cannot decode the kubelet pod list: %w", err)
	}
	return list.Items, nil
}

// bearerFile re-reads the token on every request, so rotated projected tokens
// keep working.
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
