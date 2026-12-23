// Package kube is a small client for the few Kubernetes API calls ort-runner
// makes: Jobs and ConfigMaps get and create, Pods get, list and delete, and
// the server version. It replaces k8s.io/client-go and only runs in-cluster.
package kube

import (
	"bytes"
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
	"strconv"
	"strings"
	"sync"
	"time"
)

// Interface is what the controller needs from the Kubernetes API.
type Interface interface {
	GetPod(ctx context.Context, namespace, name string) (*Pod, error)
	ListPods(ctx context.Context, namespace, labelSelector string) (*PodList, error)
	DeletePod(ctx context.Context, namespace, name string) error
	GetJob(ctx context.Context, namespace, name string) (*Job, error)
	CreateJob(ctx context.Context, job *Job) (*Job, error)
	GetConfigMap(ctx context.Context, namespace, name string) (*ConfigMap, error)
	CreateConfigMap(ctx context.Context, configMap *ConfigMap) (*ConfigMap, error)
}

const (
	serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"
	// requestTimeout bounds one API call; ort-runner never watches.
	requestTimeout = time.Minute
	// maxRetries matches client-go: a 429 or 5xx answer with Retry-After is
	// retried, because the API server did not handle the request.
	maxRetries    = 10
	maxRetryAfter = 10 * time.Second
	// maxErrorBody limits how much of an error response is read.
	maxErrorBody = 1 << 20
)

// ErrNotInCluster is returned outside a Kubernetes Pod.
var ErrNotInCluster = errors.New("unable to load in-cluster configuration, KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT must be defined")

// Config configures a Client.
type Config struct {
	// Host is the API server URL, such as https://10.0.0.1:443.
	Host string
	// TokenFile holds the bearer token. It is read again before every request:
	// the kubelet rotates projected service account tokens.
	TokenFile string
	// CAFile holds the certificates that sign the API server certificate.
	CAFile string
	// UserAgent is sent with every request.
	UserAgent string
	// HTTPClient replaces the client built from CAFile, for tests.
	HTTPClient *http.Client
}

// InClusterConfig reads the API server address from the environment and uses
// the service account token and CA of the Pod, like rest.InClusterConfig.
func InClusterConfig(userAgent string) (Config, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return Config{}, ErrNotInCluster
	}
	return Config{
		Host:      "https://" + net.JoinHostPort(host, port),
		TokenFile: serviceAccountDir + "/token",
		CAFile:    serviceAccountDir + "/ca.crt",
		UserAgent: userAgent,
	}, nil
}

// Client calls the Kubernetes API with JSON. It is safe for concurrent use.
type Client struct {
	base      *url.URL
	http      *http.Client
	tokenFile string
	userAgent string

	mu    sync.Mutex
	token string
}

var _ Interface = (*Client)(nil)

// New returns a client for cfg. It reads the token once, so a Pod without a
// service account token fails at once.
func New(cfg Config) (*Client, error) {
	base, err := url.Parse(cfg.Host)
	if err != nil || base.Host == "" || (base.Scheme != "https" && base.Scheme != "http") {
		return nil, fmt.Errorf("invalid Kubernetes API host %q", cfg.Host)
	}
	client := &Client{base: base, http: cfg.HTTPClient, tokenFile: cfg.TokenFile, userAgent: cfg.UserAgent}
	if client.http == nil {
		client.http, err = httpClient(cfg.CAFile)
		if err != nil {
			return nil, err
		}
	}
	if cfg.TokenFile != "" {
		if _, err := client.bearerToken(); err != nil {
			return nil, err
		}
	}
	return client, nil
}

func httpClient(caFile string) (*http.Client, error) {
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		data, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read Kubernetes CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(data) {
			return nil, fmt.Errorf("no certificates in %s", caFile)
		}
		tlsConfig.RootCAs = pool
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil // in-cluster traffic never goes through a proxy
	transport.TLSClientConfig = tlsConfig
	return &http.Client{Transport: transport, Timeout: requestTimeout}, nil
}

// bearerToken reads the token file. When reading fails, the last token read
// is used, as client-go does; it may still be valid.
func (c *Client) bearerToken() (string, error) {
	data, err := os.ReadFile(c.tokenFile)
	token := strings.TrimSpace(string(data))
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil && token != "" {
		c.token = token
		return token, nil
	}
	if c.token != "" {
		return c.token, nil
	}
	if err == nil {
		err = errors.New("file is empty")
	}
	return "", fmt.Errorf("read service account token: %w", err)
}

// ServerVersion returns the version of the API server.
func (c *Client) ServerVersion(ctx context.Context) (*VersionInfo, error) {
	var info VersionInfo
	if err := c.do(ctx, http.MethodGet, "/version", nil, nil, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

func (c *Client) GetPod(ctx context.Context, namespace, name string) (*Pod, error) {
	var pod Pod
	if err := c.do(ctx, http.MethodGet, itemPath("/api/v1", namespace, "pods", name), nil, nil, &pod); err != nil {
		return nil, err
	}
	return &pod, nil
}

func (c *Client) ListPods(ctx context.Context, namespace, labelSelector string) (*PodList, error) {
	var query url.Values
	if labelSelector != "" {
		query = url.Values{"labelSelector": {labelSelector}}
	}
	var pods PodList
	if err := c.do(ctx, http.MethodGet, collectionPath("/api/v1", namespace, "pods"), query, nil, &pods); err != nil {
		return nil, err
	}
	return &pods, nil
}

// deleteOptions is the body client-go sends with a delete without options.
var deleteOptions = TypeMeta{Kind: "DeleteOptions", APIVersion: "v1"}

func (c *Client) DeletePod(ctx context.Context, namespace, name string) error {
	return c.do(ctx, http.MethodDelete, itemPath("/api/v1", namespace, "pods", name), nil, deleteOptions, nil)
}

func (c *Client) GetJob(ctx context.Context, namespace, name string) (*Job, error) {
	var job Job
	if err := c.do(ctx, http.MethodGet, itemPath("/apis/batch/v1", namespace, "jobs", name), nil, nil, &job); err != nil {
		return nil, err
	}
	return &job, nil
}

func (c *Client) CreateJob(ctx context.Context, job *Job) (*Job, error) {
	body := *job
	body.TypeMeta = TypeMeta{Kind: "Job", APIVersion: "batch/v1"}
	var created Job
	if err := c.do(ctx, http.MethodPost, collectionPath("/apis/batch/v1", job.Namespace, "jobs"), nil, &body, &created); err != nil {
		return nil, err
	}
	return &created, nil
}

func (c *Client) GetConfigMap(ctx context.Context, namespace, name string) (*ConfigMap, error) {
	var configMap ConfigMap
	if err := c.do(ctx, http.MethodGet, itemPath("/api/v1", namespace, "configmaps", name), nil, nil, &configMap); err != nil {
		return nil, err
	}
	return &configMap, nil
}

func (c *Client) CreateConfigMap(ctx context.Context, configMap *ConfigMap) (*ConfigMap, error) {
	body := *configMap
	body.TypeMeta = TypeMeta{Kind: "ConfigMap", APIVersion: "v1"}
	var created ConfigMap
	if err := c.do(ctx, http.MethodPost, collectionPath("/api/v1", configMap.Namespace, "configmaps"), nil, &body, &created); err != nil {
		return nil, err
	}
	return &created, nil
}

func collectionPath(group, namespace, resource string) string {
	return group + "/namespaces/" + url.PathEscape(namespace) + "/" + resource
}

// itemPath ends in a slash without a name, which do refuses.
func itemPath(group, namespace, resource, name string) string {
	return collectionPath(group, namespace, resource) + "/" + url.PathEscape(name)
}

// do sends one API request and decodes a 2xx answer into out.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, in, out any) error {
	if strings.Contains(path, "/namespaces//") || strings.HasSuffix(path, "/") {
		return fmt.Errorf("%s %s: namespace and name are required", method, path)
	}
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
	}
	target := c.base.JoinPath(path)
	target.RawQuery = query.Encode()
	for attempt := 0; ; attempt++ {
		response, err := c.send(ctx, method, target.String(), body)
		if err != nil {
			return fmt.Errorf("%s %s: %w", method, path, err)
		}
		if response.StatusCode >= 200 && response.StatusCode < 300 {
			err := decode(response, out)
			if err != nil {
				return fmt.Errorf("%s %s: decode response: %w", method, path, err)
			}
			return nil
		}
		statusErr := readStatus(method, response)
		if wait, ok := retryAfter(response); ok && attempt < maxRetries {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
				continue
			}
		}
		return statusErr
	}
}

func (c *Client) send(ctx context.Context, method, target string, body []byte) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if c.userAgent != "" {
		request.Header.Set("User-Agent", c.userAgent)
	}
	if c.tokenFile != "" {
		token, err := c.bearerToken()
		if err != nil {
			return nil, err
		}
		request.Header.Set("Authorization", "Bearer "+token)
	}
	return c.http.Do(request)
}

func decode(response *http.Response, out any) error {
	defer func() { _ = response.Body.Close() }()
	if out == nil {
		_, err := io.Copy(io.Discard, response.Body)
		return err
	}
	return json.NewDecoder(response.Body).Decode(out)
}

func readStatus(method string, response *http.Response) *StatusError {
	defer func() { _ = response.Body.Close() }()
	data, _ := io.ReadAll(io.LimitReader(response.Body, maxErrorBody))
	result := &StatusError{Code: response.StatusCode}
	var decoded status
	if json.Unmarshal(data, &decoded) == nil && decoded.Kind == "Status" {
		result.Reason, result.Message = decoded.Reason, decoded.Message
	}
	if result.Reason == "" {
		result.Reason = reasonForCode(method, response.StatusCode)
	}
	return result
}

// retryAfter reports whether the API server asked to retry, and when.
func retryAfter(response *http.Response) (time.Duration, bool) {
	if response.StatusCode != http.StatusTooManyRequests && response.StatusCode < 500 {
		return 0, false
	}
	seconds, err := strconv.Atoi(response.Header.Get("Retry-After"))
	if err != nil || seconds < 0 {
		return 0, false
	}
	return min(time.Duration(seconds)*time.Second, maxRetryAfter), true
}
