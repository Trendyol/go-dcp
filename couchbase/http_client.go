package couchbase

import (
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/bytedance/sonic"
	"github.com/valyala/fasthttp"
)

const maxCouchbaseBucketNameLen = 100

type PoolsResult struct {
	ImplementationVersion string `json:"implementationVersion"`
}

type BucketInfo struct {
	BucketType     string `json:"bucketType"`
	StorageBackend string `json:"storageBackend"`
}

func (b *BucketInfo) IsEphemeral() bool {
	return b.BucketType == "ephemeral"
}

func (b *BucketInfo) IsMagma() bool {
	return b.StorageBackend == "magma"
}

type HTTPClient interface {
	Connect() error
	GetVersion() (*Version, error)
	GetBucketInfo() (*BucketInfo, error)
}

type httpClient struct {
	config     *config.Dcp
	httpClient *fasthttp.Client
	client     Client
	baseURL    string
	mu         sync.RWMutex
	timeout    time.Duration
}

func validateMgmtEndpoint(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("couchbase ping returned empty management endpoint")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("invalid couchbase management endpoint: %w", err)
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("invalid couchbase management endpoint scheme or host: %q", sanitizeHostForLog(trimmed))
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("invalid couchbase management endpoint: unexpected userinfo, query, or fragment")
	}
	if u.Path != "" && u.Path != "/" {
		return "", fmt.Errorf("invalid couchbase management endpoint path: %q", u.Path)
	}
	return scheme + "://" + u.Host, nil
}

func isValidBucketName(bucket string) bool {
	if len(bucket) == 0 || len(bucket) > maxCouchbaseBucketNameLen || bucket == "." || bucket == ".." {
		return false
	}
	for i := range len(bucket) {
		ch := bucket[i]
		if ch < 0x20 || ch == 0x7f || ch == '/' || ch == '\\' || ch == '?' || ch == '#' {
			return false
		}
	}
	if decoded, err := url.PathUnescape(bucket); err == nil {
		if decoded == "." || decoded == ".." || strings.ContainsAny(decoded, "/\\?#") {
			return false
		}
	}
	return true
}

func (h *httpClient) getBaseURL() string {
	h.mu.RLock()
	baseURL := h.baseURL
	h.mu.RUnlock()
	return strings.TrimRight(baseURL, "/")
}

func (h *httpClient) Connect() error {
	if h.client == nil {
		return errNilAgent
	}
	pingResult, err := h.client.Ping()
	if err != nil {
		logger.Log.Error("error while connecting as http to couchbase", "error", err)
		return err
	}
	if pingResult == nil {
		return errors.New("couchbase ping returned empty management endpoint")
	}
	validated, err := validateMgmtEndpoint(pingResult.MgmtEndpoint)
	if err != nil {
		return err
	}

	h.mu.Lock()
	h.baseURL = validated
	h.mu.Unlock()

	return nil
}

func (h *httpClient) requiresHTTPS() bool {
	return h.config != nil && (h.config.SecureConnection || hostsRequireTLS(h.config.Hosts))
}

func (h *httpClient) doRequest(baseURL string, req *fasthttp.Request, v interface{}) error {
	if h.config == nil {
		return errors.New("couchbase http client config is nil")
	}
	if h.requiresHTTPS() && !strings.HasPrefix(strings.ToLower(baseURL), "https://") {
		return errors.New("refusing to send credentials over non-https endpoint when secureConnection is enabled")
	}

	req.SetConnectionClose()
	req.Header.Set(
		"Authorization",
		"Basic "+base64.StdEncoding.EncodeToString([]byte(h.config.Username+":"+h.config.Password)),
	)

	res := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(res)

	timeout := h.timeout
	if timeout <= 0 {
		timeout = time.Minute
	}

	err := h.httpClient.DoTimeout(req, res, timeout)
	if err != nil {
		return err
	}

	statusCode := res.StatusCode()
	if statusCode < fasthttp.StatusOK || statusCode >= fasthttp.StatusMultipleChoices {
		return fmt.Errorf("couchbase http request failed with status code %d", statusCode)
	}

	err = sonic.Unmarshal(res.Body(), v)
	if err != nil {
		return err
	}

	return nil
}

func (h *httpClient) GetVersion() (*Version, error) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)

	baseURL := h.getBaseURL()
	req.URI().DisablePathNormalizing = true
	req.SetRequestURI(fmt.Sprintf("%v/pools", baseURL))
	req.Header.SetMethod("GET")

	var result PoolsResult
	err := h.doRequest(baseURL, req, &result)
	if err != nil {
		return nil, err
	}

	version, err := nodeVersionFromString(result.ImplementationVersion)
	if err != nil {
		return nil, err
	}

	return version, nil
}

func (h *httpClient) GetBucketInfo() (*BucketInfo, error) {
	if h.config == nil {
		return nil, errors.New("couchbase http client config is nil")
	}
	bucket := h.config.BucketName
	if !isValidBucketName(bucket) {
		return nil, fmt.Errorf("invalid bucket name %q", bucket)
	}

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)

	baseURL := h.getBaseURL()
	req.URI().DisablePathNormalizing = true
	req.SetRequestURI(fmt.Sprintf("%v/pools/default/buckets/%s", baseURL, url.PathEscape(bucket)))
	req.Header.SetMethod("GET")

	var result BucketInfo
	err := h.doRequest(baseURL, req, &result)
	if err != nil {
		return nil, err
	}

	return &result, nil
}

func NewHTTPClient(cfg *config.Dcp, client Client) HTTPClient {
	maxAttempts := 1
	timeout := time.Minute
	if cfg != nil {
		if cfg.MaxIdemponentCallAttempts > 0 {
			maxAttempts = cfg.MaxIdemponentCallAttempts
		}
		if cfg.ConnectionTimeout > 0 {
			timeout = cfg.ConnectionTimeout
		}
	}

	const maxHTTPResponseBodySize = 16 * 1024 * 1024
	fc := &fasthttp.Client{
		MaxIdemponentCallAttempts: maxAttempts,
		MaxResponseBodySize:       maxHTTPResponseBodySize,
		DisablePathNormalizing:    true,
		ReadTimeout:               timeout,
		WriteTimeout:              timeout,
		DialDualStack:             true,
		Dial: func(addr string) (net.Conn, error) {
			return fasthttp.DialDualStackTimeout(addr, timeout)
		},
	}

	if cfg != nil && (cfg.SecureConnection || hostsRequireTLS(cfg.Hosts)) {
		tlsConfig := &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
		if cfg.RootCAPath != "" {
			tlsConfig.RootCAs = CreateTLSRootCaProvider(cfg.RootCAPath)()
		}
		fc.TLSConfig = tlsConfig
	}

	return &httpClient{
		config:     cfg,
		httpClient: fc,
		client:     client,
		timeout:    timeout,
	}
}
