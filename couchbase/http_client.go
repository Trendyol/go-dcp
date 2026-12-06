package couchbase

import (
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/bytedance/sonic"
	"github.com/valyala/fasthttp"
)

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
	timeout    time.Duration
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
	if pingResult == nil || pingResult.MgmtEndpoint == "" {
		return errors.New("couchbase ping returned empty management endpoint")
	}

	h.baseURL = strings.TrimRight(pingResult.MgmtEndpoint, "/")

	return nil
}

func (h *httpClient) requiresHTTPS() bool {
	return h.config != nil && (h.config.SecureConnection || hostsRequireTLS(h.config.Hosts))
}

func (h *httpClient) doRequest(req *fasthttp.Request, v interface{}) error {
	if h.requiresHTTPS() && !strings.HasPrefix(strings.ToLower(h.baseURL), "https://") {
		return errors.New("refusing to send credentials over non-https endpoint when secureConnection is enabled")
	}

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

	baseURL := strings.TrimRight(h.baseURL, "/")
	req.SetRequestURI(fmt.Sprintf("%v/pools", baseURL))
	req.Header.SetMethod("GET")

	var result PoolsResult
	err := h.doRequest(req, &result)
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
	bucket := h.config.BucketName
	if bucket == "" || bucket == "." || bucket == ".." {
		return nil, fmt.Errorf("invalid bucket name %q", bucket)
	}

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)

	baseURL := strings.TrimRight(h.baseURL, "/")
	req.SetRequestURI(fmt.Sprintf("%v/pools/default/buckets/%s", baseURL, url.PathEscape(bucket)))
	req.Header.SetMethod("GET")

	var result BucketInfo
	err := h.doRequest(req, &result)
	if err != nil {
		return nil, err
	}

	return &result, nil
}

func NewHTTPClient(config *config.Dcp, client Client) HTTPClient {
	maxAttempts := config.MaxIdemponentCallAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}

	timeout := config.ConnectionTimeout
	if timeout <= 0 {
		timeout = time.Minute
	}

	const maxHTTPResponseBodySize = 16 * 1024 * 1024
	fc := &fasthttp.Client{
		MaxIdemponentCallAttempts: maxAttempts,
		MaxResponseBodySize:       maxHTTPResponseBodySize,
		ReadTimeout:               timeout,
		WriteTimeout:              timeout,
		DialDualStack:             true,
	}

	if config.SecureConnection || hostsRequireTLS(config.Hosts) {
		tlsConfig := &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
		if config.RootCAPath != "" {
			tlsConfig.RootCAs = CreateTLSRootCaProvider(config.RootCAPath)()
		}
		fc.TLSConfig = tlsConfig
	}

	return &httpClient{
		config:     config,
		httpClient: fc,
		client:     client,
		timeout:    timeout,
	}
}
