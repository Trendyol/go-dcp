package integration

import (
	"bytes"
	"context"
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
	"sync/atomic"
	"testing"
	"time"

	godcp "github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
)

type clusterEnv struct {
	hosts       []string
	username    string
	password    string
	http        *http.Client
	versionOnce sync.Once
	verRaw      string
	verMajor    int
	verMinor    int
	verPatch    int
	verErr      error
}

type cbNodeInfo struct {
	OTPNode           string   `json:"otpNode"`
	Hostname          string   `json:"hostname"`
	Status            string   `json:"status"`
	ClusterMembership string   `json:"clusterMembership"`
	Services          []string `json:"services"`
}

type cbPoolsDefault struct {
	Nodes           []cbNodeInfo `json:"nodes"`
	RebalanceStatus string       `json:"rebalanceStatus"`
}

func getClusterEnv(t *testing.T) *clusterEnv {
	t.Helper()
	hostsEnv := os.Getenv("CB_HOSTS")
	hosts := []string{"13.37.11.2:8091", "13.37.11.3:8091", "13.37.11.4:8091"}
	if hostsEnv != "" {
		parts := strings.Split(hostsEnv, ",")
		hosts = make([]string, 0, len(parts))
		for _, p := range parts {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				hosts = append(hosts, trimmed)
			}
		}
	}

	user := os.Getenv("CB_USERNAME")
	if user == "" {
		user = "user"
	}
	pass := os.Getenv("CB_PASSWORD")
	if pass == "" {
		pass = "123456"
	}

	env := &clusterEnv{
		hosts:    hosts,
		username: user,
		password: pass,
		http:     &http.Client{Timeout: 15 * time.Second},
	}

	if !env.isReachable() {
		req := strings.ToLower(strings.TrimSpace(os.Getenv("CB_REQUIRE_CLUSTER")))
		if req == "1" || req == "true" {
			t.Fatalf("Couchbase cluster at %v is not reachable (CB_REQUIRE_CLUSTER=%s)", hosts, req)
		}
		t.Skipf("Couchbase cluster at %v is not reachable (start with `make create-cluster` or set CB_HOSTS)", hosts)
	}
	return env
}

var (
	clusterReachableOnce sync.Once
	clusterReachableVal  bool
)

func (e *clusterEnv) isReachable() bool {
	clusterReachableOnce.Do(func() {
		probeClient := &http.Client{Timeout: 2 * time.Second}
		var wg sync.WaitGroup
		var ok atomic.Bool
		for _, h := range e.hosts {
			wg.Add(1)
			go func(host string) {
				defer wg.Done()
				req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("http://%s/pools", host), nil)
				if err != nil {
					return
				}
				req.SetBasicAuth(e.username, e.password)
				resp, err := probeClient.Do(req)
				if err == nil {
					_ = resp.Body.Close()
					if resp.StatusCode == http.StatusOK {
						ok.Store(true)
					}
				}
			}(h)
		}
		wg.Wait()
		clusterReachableVal = ok.Load()
	})
	return clusterReachableVal
}

func (e *clusterEnv) doREST(method, path, contentType, body string) (*http.Response, error) {
	var lastErr error
	for _, h := range e.hosts {
		u := fmt.Sprintf("http://%s%s", h, path)
		req, err := http.NewRequest(method, u, strings.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.SetBasicAuth(e.username, e.password)
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		resp, err := e.http.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		return resp, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no couchbase hosts configured")
	}
	return nil, lastErr
}

func (e *clusterEnv) mustREST(t *testing.T, method, path string, form url.Values) []byte {
	t.Helper()
	var body, ct string
	if form != nil {
		body = form.Encode()
		ct = "application/x-www-form-urlencoded"
	}
	resp, err := e.doREST(method, path, ct, body)
	if err != nil {
		t.Fatalf("REST %s %s failed: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		t.Fatalf("REST %s %s status=%d body=%s", method, path, resp.StatusCode, string(b))
	}
	return b
}

func (e *clusterEnv) tryGetPoolsDefault() (cbPoolsDefault, error) {
	resp, err := e.doREST(http.MethodGet, "/pools/default", "", "")
	if err != nil {
		return cbPoolsDefault{}, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return cbPoolsDefault{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return cbPoolsDefault{}, fmt.Errorf("GET /pools/default status=%d body=%s", resp.StatusCode, string(b))
	}
	var pd cbPoolsDefault
	if err := json.Unmarshal(b, &pd); err != nil {
		return cbPoolsDefault{}, fmt.Errorf("unmarshal /pools/default: %w", err)
	}
	return pd, nil
}

func (e *clusterEnv) getPoolsDefault(t *testing.T) cbPoolsDefault {
	t.Helper()
	pd, err := e.tryGetPoolsDefault()
	if err != nil {
		t.Fatalf("get /pools/default: %v", err)
	}
	return pd
}

func parseServerVersion(raw string) (int, int, int, error) {
	trimmed := strings.TrimSpace(raw)
	if dash := strings.IndexByte(trimmed, '-'); dash != -1 {
		trimmed = trimmed[:dash]
	}
	parts := strings.Split(trimmed, ".")
	if len(parts) < 2 {
		return 0, 0, 0, fmt.Errorf("invalid server version %q", raw)
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid major version in %q: %w", raw, err)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid minor version in %q: %w", raw, err)
	}
	patch := 0
	if len(parts) >= 3 {
		patch, err = strconv.Atoi(parts[2])
		if err != nil {
			return 0, 0, 0, fmt.Errorf("invalid patch version in %q: %w", raw, err)
		}
	}
	return major, minor, patch, nil
}

func (e *clusterEnv) loadServerVersion() {
	e.versionOnce.Do(func() {
		resp, err := e.doREST(http.MethodGet, "/pools", "", "")
		if err == nil {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				b, readErr := io.ReadAll(resp.Body)
				if readErr == nil {
					var pools struct {
						ImplementationVersion string `json:"implementationVersion"`
					}
					if json.Unmarshal(b, &pools) == nil && pools.ImplementationVersion != "" {
						e.verRaw = pools.ImplementationVersion
						e.verMajor, e.verMinor, e.verPatch, e.verErr = parseServerVersion(pools.ImplementationVersion)
						return
					}
				}
			}
		}
		if envVer := strings.TrimSpace(os.Getenv("CB_VERSION")); envVer != "" {
			e.verRaw = envVer
			e.verMajor, e.verMinor, e.verPatch, e.verErr = parseServerVersion(envVer)
			return
		}
		e.verErr = fmt.Errorf("could not determine Couchbase server version from /pools or CB_VERSION: %v", err)
	})
}

func (e *clusterEnv) serverVersion(t *testing.T) (int, int, int) {
	t.Helper()
	e.loadServerVersion()
	if e.verErr != nil {
		t.Fatalf("determine server version: %v", e.verErr)
	}
	return e.verMajor, e.verMinor, e.verPatch
}

func (e *clusterEnv) serverVersionString(t *testing.T) string {
	t.Helper()
	e.loadServerVersion()
	if e.verErr != nil {
		t.Fatalf("determine server version: %v", e.verErr)
	}
	return e.verRaw
}

func (e *clusterEnv) versionAtLeast(t *testing.T, major, minor int) bool {
	t.Helper()
	gotMajor, gotMinor, _ := e.serverVersion(t)
	if gotMajor != major {
		return gotMajor > major
	}
	return gotMinor >= minor
}

func (e *clusterEnv) createBucket(t *testing.T, name, bucketType string, ramMB, replicas int) {
	t.Helper()
	e.createBucketWithCompression(t, name, bucketType, ramMB, replicas, "")
}

func (e *clusterEnv) createBucketWithCompression(t *testing.T, name, bucketType string, ramMB, replicas int, compressionMode string) {
	t.Helper()
	// Delete any leftover bucket with the same name first and wait until RAM is reclaimed.
	_ = e.deleteBucketIgnoreNotFound(name)
	e.waitBucketDeleted(name, 30*time.Second)

	form := url.Values{
		"name":          {name},
		"bucketType":    {bucketType},
		"ramQuotaMB":    {fmt.Sprintf("%d", ramMB)},
		"replicaNumber": {fmt.Sprintf("%d", replicas)},
		"flushEnabled":  {"1"},
	}
	if !e.versionAtLeast(t, 6, 0) {
		form.Set("authType", "sasl")
	}
	if compressionMode != "" {
		form.Set("compressionMode", compressionMode)
	}
	e.mustREST(t, http.MethodPost, "/pools/default/buckets", form)

	t.Cleanup(func() {
		_ = e.deleteBucketIgnoreNotFound(name)
		e.waitBucketDeleted(name, 30*time.Second)
	})

	e.waitBucketHealthy(t, name)
}

func (e *clusterEnv) deleteBucketIgnoreNotFound(name string) error {
	resp, err := e.doREST(http.MethodDelete, "/pools/default/buckets/"+url.PathEscape(name), "", "")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func (e *clusterEnv) waitBucketDeleted(name string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := e.doREST(http.MethodGet, "/pools/default/buckets/"+url.PathEscape(name), "", "")
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func (e *clusterEnv) waitBucketHealthy(t *testing.T, name string) {
	t.Helper()
	waitForCondition(t, 60*time.Second, fmt.Sprintf("bucket %s healthy", name), func() bool {
		resp, err := e.doREST(http.MethodGet, "/pools/default/buckets/"+url.PathEscape(name), "", "")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return false
		}
		b, _ := io.ReadAll(resp.Body)
		var parsed struct {
			Nodes []struct {
				Status string `json:"status"`
			} `json:"nodes"`
		}
		if json.Unmarshal(b, &parsed) != nil || len(parsed.Nodes) == 0 {
			return false
		}
		for _, n := range parsed.Nodes {
			if n.Status != "healthy" {
				return false
			}
		}
		return true
	})

	// Also confirm a KV Set succeeds against the newly created bucket before starting DCP.
	waitForCondition(t, 30*time.Second, fmt.Sprintf("bucket %s kv ready", name), func() bool {
		cfg := e.baseConfig(name, "kv-probe")
		cl := couchbase.NewClient(cfg)
		if err := cl.Connect(); err != nil {
			return false
		}
		defer cl.Close()
		_, err := cl.Ping()
		return err == nil
	})
}

func (e *clusterEnv) flushBucket(t *testing.T, name string) {
	t.Helper()
	e.mustREST(t, http.MethodPost, fmt.Sprintf("/pools/default/buckets/%s/controller/doFlush", url.PathEscape(name)), nil)
	// Wait briefly for flush to propagate across all vBuckets.
	time.Sleep(2 * time.Second)
	e.waitBucketHealthy(t, name)
}

func (e *clusterEnv) createScope(t *testing.T, bucket, scope string) {
	t.Helper()
	scopePath := fmt.Sprintf("/pools/default/buckets/%s/scopes", url.PathEscape(bucket))
	e.mustREST(t, http.MethodPost, scopePath, url.Values{"name": {scope}})
}

func (e *clusterEnv) deleteScope(t *testing.T, bucket, scope string) {
	t.Helper()
	scopePath := fmt.Sprintf("/pools/default/buckets/%s/scopes/%s", url.PathEscape(bucket), url.PathEscape(scope))
	e.mustREST(t, http.MethodDelete, scopePath, nil)
}

func (e *clusterEnv) createCollection(t *testing.T, bucket, scope, collection string) {
	t.Helper()
	e.createCollectionWithTTL(t, bucket, scope, collection, 0)
}

func (e *clusterEnv) createCollectionWithTTL(t *testing.T, bucket, scope, collection string, maxTTL int) {
	t.Helper()
	colPath := fmt.Sprintf("/pools/default/buckets/%s/scopes/%s/collections", url.PathEscape(bucket), url.PathEscape(scope))
	form := url.Values{"name": {collection}}
	if maxTTL > 0 {
		form.Set("maxTTL", fmt.Sprintf("%d", maxTTL))
	}
	e.mustREST(t, http.MethodPost, colPath, form)
	time.Sleep(time.Second)
}

func (e *clusterEnv) modifyCollectionTTL(t *testing.T, bucket, scope, collection string, maxTTL int) bool {
	t.Helper()
	colPath := fmt.Sprintf(
		"/pools/default/buckets/%s/scopes/%s/collections/%s",
		url.PathEscape(bucket), url.PathEscape(scope), url.PathEscape(collection),
	)
	form := url.Values{"maxTTL": {fmt.Sprintf("%d", maxTTL)}}
	resp, err := e.doREST(http.MethodPatch, colPath, "application/x-www-form-urlencoded", form.Encode())
	if err != nil {
		t.Fatalf("PATCH %s failed: %v", colPath, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	// PATCH collection maxTTL is supported in Couchbase Server 7.6+.
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

func (e *clusterEnv) deleteCollection(t *testing.T, bucket, scope, collection string) {
	t.Helper()
	colPath := fmt.Sprintf(
		"/pools/default/buckets/%s/scopes/%s/collections/%s",
		url.PathEscape(bucket), url.PathEscape(scope), url.PathEscape(collection),
	)
	e.mustREST(t, http.MethodDelete, colPath, nil)
}

func (e *clusterEnv) waitRebalanceIdle(t *testing.T, timeout time.Duration) {
	t.Helper()
	waitForCondition(t, timeout, "cluster rebalance idle", func() bool {
		pd, err := e.tryGetPoolsDefault()
		if err != nil {
			return false
		}
		return pd.RebalanceStatus == "none"
	})
}

func (e *clusterEnv) waitNodeFailedOver(t *testing.T, targetOTPNode string, timeout time.Duration) {
	t.Helper()
	waitForCondition(t, timeout, fmt.Sprintf("node %s failed over and rebalance idle", targetOTPNode), func() bool {
		pd, err := e.tryGetPoolsDefault()
		if err != nil || pd.RebalanceStatus != "none" {
			return false
		}
		for _, n := range pd.Nodes {
			if n.OTPNode == targetOTPNode {
				return n.ClusterMembership == "inactiveFailed"
			}
		}
		return false
	})
}

func (e *clusterEnv) waitClusterActiveAndHealthy(t *testing.T, timeout time.Duration) {
	t.Helper()
	// Require two consecutive healthy polls spaced out slightly so asynchronous
	// rebalance/failover transitions cannot slip past a single stale poll.
	stableChecks := 0
	waitForCondition(t, timeout, "all cluster nodes active and healthy", func() bool {
		pd, err := e.tryGetPoolsDefault()
		if err != nil || pd.RebalanceStatus != "none" || len(pd.Nodes) == 0 {
			stableChecks = 0
			return false
		}
		for _, n := range pd.Nodes {
			if n.Status != "healthy" || n.ClusterMembership != "active" {
				stableChecks = 0
				return false
			}
		}
		stableChecks++
		return stableChecks >= 2
	})
}

func (e *clusterEnv) baseConfig(bucket, groupName string) *config.Dcp {
	logLevel := strings.TrimSpace(os.Getenv("CB_LOG_LEVEL"))
	if logLevel == "" {
		logLevel = "error"
	}
	cfg := &config.Dcp{
		Hosts:              append([]string(nil), e.hosts...),
		Username:           e.username,
		Password:           e.password,
		BucketName:         bucket,
		ConnectionTimeout:  30 * time.Second,
		Logging:            config.Logging{Level: logLevel},
		API:                config.API{Disabled: true},
		HealthCheck:        config.HealthCheck{Disabled: true},
		RollbackMitigation: config.RollbackMitigation{Disabled: true},
		Metadata:           config.Metadata{Type: config.MetadataTypeNoop},
		Checkpoint: config.Checkpoint{
			Type:      "auto",
			Interval:  time.Second,
			Timeout:   15 * time.Second,
			AutoReset: "earliest",
		},
		Dcp: config.ExternalDcp{
			ConnectionTimeout: 30 * time.Second,
			Group: config.DCPGroup{
				Name: groupName,
				Membership: config.DCPGroupMembership{
					Type:           "static",
					MemberNumber:   1,
					TotalMembers:   1,
					RebalanceDelay: 2 * time.Second,
				},
			},
		},
	}
	cfg.ApplyDefaults()
	return cfg
}

func (e *clusterEnv) connectKVClient(t *testing.T, bucket string) couchbase.Client {
	t.Helper()
	cfg := e.baseConfig(bucket, "kv-writer")
	cl := couchbase.NewClient(cfg)
	if err := cl.Connect(); err != nil {
		t.Fatalf("connect KV client for bucket %s: %v", bucket, err)
	}
	t.Cleanup(func() { cl.Close() })
	return cl
}

func writeDocsWithOptions(
	t *testing.T,
	client couchbase.Client,
	scope, collection, prefix string,
	start, count int,
	payload string,
	expirySec uint32,
) []string {
	t.Helper()
	keys := make([]string, count)
	var wg sync.WaitGroup
	errCh := make(chan error, count)

	sem := make(chan struct{}, 32)
	for i := range count {
		key := fmt.Sprintf("%s-%d", prefix, start+i)
		keys[i] = key
		wg.Add(1)
		sem <- struct{}{}
		go func(k string) {
			defer wg.Done()
			defer func() { <-sem }()

			var err error
			for attempt := range 10 {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				err = couchbase.CreateDocument(
					ctx,
					client.GetAgent(),
					scope,
					collection,
					[]byte(k),
					[]byte(payload),
					0,
					expirySec,
				)
				cancel()
				if err == nil {
					return
				}
				if attempt < 9 {
					time.Sleep(500 * time.Millisecond)
				}
			}
			errCh <- fmt.Errorf("set %s: %w", k, err)
		}(key)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("writeDocs failed: %v", err)
	}
	return keys
}

func deleteDocs(t *testing.T, client couchbase.Client, scope, collection string, keys []string) {
	t.Helper()
	var wg sync.WaitGroup
	errCh := make(chan error, len(keys))
	sem := make(chan struct{}, 32)
	for _, key := range keys {
		wg.Add(1)
		sem <- struct{}{}
		go func(k string) {
			defer wg.Done()
			defer func() { <-sem }()

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if err := couchbase.DeleteDocument(ctx, client.GetAgent(), scope, collection, []byte(k)); err != nil {
				errCh <- fmt.Errorf("delete %s: %w", k, err)
			}
		}(key)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("deleteDocs failed: %v", err)
	}
}

type eventTracker struct {
	mu          sync.Mutex
	mutations   map[string]string
	mutCounts   map[string]int
	deletions   map[string]int
	expirations map[string]int
	vbSeen      map[uint16]int
	metaLeaked  atomic.Int32
}

func newEventTracker() *eventTracker {
	return &eventTracker{
		mutations:   make(map[string]string),
		mutCounts:   make(map[string]int),
		deletions:   make(map[string]int),
		expirations: make(map[string]int),
		vbSeen:      make(map[uint16]int),
	}
}

func (tr *eventTracker) listener(ctx *models.ListenerContext) {
	switch ev := ctx.Event.(type) {
	case models.DcpMutation:
		k := string(ev.Key)
		if strings.HasPrefix(k, "_connector:") {
			tr.metaLeaked.Add(1)
		}
		tr.mu.Lock()
		tr.mutations[k] = string(ev.Value)
		tr.mutCounts[k]++
		tr.vbSeen[ev.VbID]++
		tr.mu.Unlock()
	case models.DcpDeletion:
		tr.mu.Lock()
		tr.deletions[string(ev.Key)]++
		tr.vbSeen[ev.VbID]++
		tr.mu.Unlock()
	case models.DcpExpiration:
		tr.mu.Lock()
		tr.expirations[string(ev.Key)]++
		tr.vbSeen[ev.VbID]++
		tr.mu.Unlock()
	}
	ctx.Ack()
}

func (tr *eventTracker) hasAllMutationsWithPrefix(prefix string, start, count int) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for i := range count {
		k := fmt.Sprintf("%s-%d", prefix, start+i)
		if _, ok := tr.mutations[k]; !ok {
			return false
		}
	}
	return true
}

func (tr *eventTracker) hasAllMutationsWithPayload(prefix string, start, count int, wantPayload string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for i := range count {
		k := fmt.Sprintf("%s-%d", prefix, start+i)
		if got, ok := tr.mutations[k]; !ok || got != wantPayload {
			return false
		}
	}
	return true
}

func (tr *eventTracker) hasAllDeletions(keys []string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for _, k := range keys {
		if tr.deletions[k] == 0 {
			return false
		}
	}
	return true
}

func (tr *eventTracker) missingMutations(prefix string, start, count int) []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var missing []string
	for i := range count {
		k := fmt.Sprintf("%s-%d", prefix, start+i)
		if _, ok := tr.mutations[k]; !ok {
			missing = append(missing, k)
		}
	}
	return missing
}

func (tr *eventTracker) snapshotMutationKeys() map[string]string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	cp := make(map[string]string, len(tr.mutations))
	for k, v := range tr.mutations {
		cp[k] = v
	}
	return cp
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	waitForConditionWithDiag(t, timeout, desc, cond, nil)
}

func waitForConditionWithDiag(t *testing.T, timeout time.Duration, desc string, cond func() bool, diag func() string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
	if diag != nil {
		t.Fatalf("timed out after %s waiting for: %s (%s)", timeout, desc, diag())
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}

func getFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func startDcpAsync(t *testing.T, cfg *config.Dcp, listener models.Listener) (godcp.Dcp, <-chan struct{}) {
	t.Helper()
	connector, err := godcp.NewDcp(cfg, listener)
	if err != nil {
		t.Fatalf("NewDcp failed: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		connector.Start()
	}()
	return connector, done
}

func waitDcpReady(t *testing.T, connector godcp.Dcp, timeout time.Duration) {
	t.Helper()
	select {
	case <-connector.WaitUntilReady():
	case <-time.After(timeout):
		connector.Close()
		t.Fatalf("timed out waiting for DCP ready after %s", timeout)
	}
}

func putMembershipInfoHTTP(t *testing.T, port, memberNumber, totalMembers int) {
	t.Helper()
	body := fmt.Sprintf(`{"memberNumber":%d,"totalMembers":%d}`, memberNumber, totalMembers)
	endpoint := fmt.Sprintf("http://127.0.0.1:%d/membership/info", port)

	waitForCondition(t, 10*time.Second, fmt.Sprintf("PUT %s", endpoint), func() bool {
		req, err := http.NewRequest(http.MethodPut, endpoint, bytes.NewBufferString(body))
		if err != nil {
			return false
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode == http.StatusOK
	})
}

func triggerRebalanceHTTP(t *testing.T, port int) {
	t.Helper()
	endpoint := fmt.Sprintf("http://127.0.0.1:%d/rebalance", port)
	resp, err := http.Get(endpoint) //nolint:gosec
	if err != nil {
		t.Fatalf("GET %s failed: %v", endpoint, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status=%d", endpoint, resp.StatusCode)
	}
}

// overwriteCheckpointsForRollback forces saved checkpoint documents in a metadata bucket
// to a diverged VbUUID and higher SeqNo so Couchbase returns a real DCPRollbackError.
func overwriteCheckpointsForRollback(
	t *testing.T,
	metaClient couchbase.Client,
	groupName, bucketUUID string,
	numVBuckets int,
	seqBump uint64,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, numVBuckets)
	sem := make(chan struct{}, 32)

	for vbID := range uint16(numVBuckets) {
		wg.Add(1)
		sem <- struct{}{}
		go func(vb uint16) {
			defer wg.Done()
			defer func() { <-sem }()

			id := []byte(fmt.Sprintf("_connector:cbgo:%s:checkpoint:%d", groupName, vb))
			data, err := couchbase.GetXattrs(ctx, metaClient.GetAgent(), "_default", "_default", id, "cbgo")
			if err != nil {
				return
			}
			var doc models.CheckpointDocument
			if err := json.Unmarshal(data, &doc); err != nil || doc.Checkpoint == nil {
				return
			}
			// Diverge VbUUID and advance SeqNo past the server's real high seqNo.
			doc.BucketUUID = bucketUUID
			doc.Checkpoint.VbUUID += 999999
			doc.Checkpoint.SeqNo += seqBump
			doc.Checkpoint.Snapshot = &models.CheckpointDocumentSnapshot{
				StartSeqNo: doc.Checkpoint.SeqNo,
				EndSeqNo:   doc.Checkpoint.SeqNo,
			}
			payload, _ := json.Marshal(&doc)
			if err := couchbase.UpsertXattrs(ctx, metaClient.GetAgent(), "_default", "_default", id, "cbgo", payload, 0); err != nil {
				errCh <- fmt.Errorf("upsert diverged checkpoint vb=%d: %w", vb, err)
			}
		}(vbID)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("overwriteCheckpointsForRollback: %v", err)
	}
}

func getBucketUUIDViaAgent(t *testing.T, client couchbase.Client) string {
	t.Helper()
	snap, err := client.GetAgent().ConfigSnapshot()
	if err != nil {
		t.Fatalf("ConfigSnapshot: %v", err)
	}
	return snap.BucketUUID()
}

func getNumVBucketsViaAgent(t *testing.T, client couchbase.Client) int {
	t.Helper()
	snap, err := client.GetAgent().ConfigSnapshot()
	if err != nil {
		t.Fatalf("ConfigSnapshot: %v", err)
	}
	n, err := snap.NumVbuckets()
	if err != nil {
		t.Fatalf("NumVbuckets: %v", err)
	}
	return n
}

// Keep gocbcore import used even if helpers evolve.
var _ gocbcore.VbUUID
