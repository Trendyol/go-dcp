//go:build k8s_integration

package k8s

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/couchbase/gocbcore/v10"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
)

const (
	cbAppLabelKey     = "app"
	cbAppLabelVal     = "dcp-cb"
	cbDeployLabelKey  = "deployment"
	cbBlueDeployName  = "dcp-cb"
	cbGreenDeployName = "dcp-cb-green"
	cbSinkName        = "event-sink"
	cbConfigMapName   = "dcp-cb-config"
)

type cbPodState struct {
	PodName         string   `json:"podName"`
	PodIP           string   `json:"podIP"`
	DeploymentRev   string   `json:"deploymentRev"`
	OwnedVBuckets   []uint16 `json:"ownedVBuckets"`
	OwnedVBCount    int      `json:"ownedVBCount"`
	RebalanceStarts int64    `json:"rebalanceStarts"`
	RebalanceEnds   int64    `json:"rebalanceEnds"`
	StreamStarts    int64    `json:"streamStarts"`
	StreamStops     int64    `json:"streamStops"`
	ReceivedTotal   int64    `json:"receivedTotal"`
	Ready           bool     `json:"ready"`
	StatusOK        bool     `json:"statusOK"`
}

type cbSinkKeyRecord struct {
	Value         string `json:"value"`
	LastPod       string `json:"lastPod"`
	DeploymentRev string `json:"deploymentRev"`
	SeqNo         uint64 `json:"seqNo"`
	Count         int    `json:"count"`
	VbID          uint16 `json:"vbID"`
}

type cbSinkSnapshot struct {
	Keys        map[string]cbSinkKeyRecord `json:"keys"`
	TotalEvents int64                      `json:"totalEvents"`
}

type cbTestEnv struct {
	hosts      []string
	username   string
	password   string
	httpClient *http.Client
}

func newCBTestEnv(t *testing.T) *cbTestEnv {
	t.Helper()
	requireCB := strings.EqualFold(os.Getenv("CB_REQUIRE_CLUSTER"), "true")
	rawHosts := strings.TrimSpace(os.Getenv("CB_HOSTS"))
	if rawHosts == "" {
		if requireCB {
			t.Fatal("CB_REQUIRE_CLUSTER=true but CB_HOSTS is empty")
		}
		t.Skip("skipping kind couchbase membership integration test: CB_HOSTS not set")
	}

	var hosts []string
	for _, h := range strings.Split(rawHosts, ",") {
		if trimmed := strings.TrimSpace(h); trimmed != "" {
			hosts = append(hosts, trimmed)
		}
	}
	if len(hosts) == 0 {
		t.Fatal("CB_HOSTS did not contain any valid host entries")
	}

	user := os.Getenv("CB_USER")
	if user == "" {
		user = "user"
	}
	pass := os.Getenv("CB_PASS")
	if pass == "" {
		pass = "123456"
	}

	env := &cbTestEnv{
		hosts:      hosts,
		username:   user,
		password:   pass,
		httpClient: &http.Client{Timeout: 15 * time.Second},
	}

	// Verify REST reachability before provisioning Kubernetes resources.
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+hosts[0]+"/pools", nil)
	if err != nil {
		t.Fatalf("build pools request: %v", err)
	}
	req.SetBasicAuth(env.username, env.password)
	resp, err := env.httpClient.Do(req)
	if err != nil {
		if requireCB {
			t.Fatalf("couchbase cluster unreachable at %s: %v", hosts[0], err)
		}
		t.Skipf("skipping kind couchbase membership integration test: couchbase unreachable: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("couchbase /pools returned HTTP %d", resp.StatusCode)
	}

	return env
}

func (e *cbTestEnv) createBucket(t *testing.T, name string, ramQuotaMB int) {
	t.Helper()
	form := url.Values{
		"name":          {name},
		"bucketType":    {"couchbase"},
		"ramQuotaMB":    {fmt.Sprintf("%d", ramQuotaMB)},
		"replicaNumber": {"0"},
		"flushEnabled":  {"1"},
	}
	// Delete stale bucket with same name if present from an interrupted run.
	_ = e.deleteBucket(name)

	deadline := time.Now().Add(45 * time.Second)
	for {
		req, err := http.NewRequestWithContext(
			context.Background(),
			http.MethodPost,
			"http://"+e.hosts[0]+"/pools/default/buckets",
			strings.NewReader(form.Encode()),
		)
		if err != nil {
			t.Fatalf("build create bucket request: %v", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.SetBasicAuth(e.username, e.password)
		resp, err := e.httpClient.Do(req)
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("create bucket %s failed: HTTP %d %s", name, resp.StatusCode, string(body))
			}
		} else if time.Now().After(deadline) {
			t.Fatalf("create bucket %s request error: %v", name, err)
		}
		time.Sleep(time.Second)
	}

	t.Cleanup(func() {
		_ = e.deleteBucket(name)
	})

	// Wait until bucket reports healthy on all cluster nodes.
	waitDeadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(waitDeadline) {
		req, _ := http.NewRequestWithContext(
			context.Background(), http.MethodGet, "http://"+e.hosts[0]+"/pools/default/buckets/"+name, nil,
		)
		req.SetBasicAuth(e.username, e.password)
		resp, err := e.httpClient.Do(req)
		if err == nil {
			var parsed struct {
				Nodes []struct {
					Status string `json:"status"`
				} `json:"nodes"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&parsed)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && len(parsed.Nodes) > 0 {
				allHealthy := true
				for _, n := range parsed.Nodes {
					if n.Status != "healthy" {
						allHealthy = false
						break
					}
				}
				if allHealthy {
					return
				}
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("bucket %s did not become healthy in time", name)
}

func (e *cbTestEnv) deleteBucket(name string) error {
	req, err := http.NewRequestWithContext(
		context.Background(), http.MethodDelete, "http://"+e.hosts[0]+"/pools/default/buckets/"+name, nil,
	)
	if err != nil {
		return err
	}
	req.SetBasicAuth(e.username, e.password)
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return nil
}

func (e *cbTestEnv) connectAgent(t *testing.T, bucket string) *gocbcore.Agent {
	t.Helper()
	var (
		agent *gocbcore.Agent
		err   error
	)
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		agent, err = couchbase.CreateAgent(e.hosts, bucket, e.username, e.password, false, "", 2048, 1, 2097152, 10*time.Second)
		if err == nil {
			t.Cleanup(func() { _ = agent.Close() })
			return agent
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("connect gocbcore agent to bucket %s: %v", bucket, err)
	return nil
}

func upsertDoc(t *testing.T, agent *gocbcore.Agent, key, val string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := couchbase.CreateDocument(ctx, agent, "_default", "_default", []byte(key), []byte(val), 0, 0); err != nil {
		t.Fatalf("upsert doc %q: %v", key, err)
	}
}

func writeDocBatch(t *testing.T, agent *gocbcore.Agent, prefix string, start, count int, val string) []string {
	t.Helper()
	keys := make([]string, count)
	var (
		wg  sync.WaitGroup
		sem = make(chan struct{}, 16)
	)
	for i := range count {
		key := fmt.Sprintf("%s-%04d", prefix, start+i)
		keys[i] = key
		wg.Add(1)
		sem <- struct{}{}
		go func(k string) {
			defer wg.Done()
			defer func() { <-sem }()
			upsertDoc(t, agent, k, val)
		}(key)
	}
	wg.Wait()
	return keys
}

type backgroundWriter struct {
	agent   *gocbcore.Agent
	prefix  string
	val     string
	stopCh  chan struct{}
	doneCh  chan struct{}
	mu      sync.Mutex
	written []string
	errCnt  atomic.Int64
}

func startBackgroundWriter(agent *gocbcore.Agent, prefix, val string) *backgroundWriter {
	bw := &backgroundWriter{
		agent:  agent,
		prefix: prefix,
		val:    val,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	go func() {
		defer close(bw.doneCh)
		ticker := time.NewTicker(80 * time.Millisecond)
		defer ticker.Stop()
		seq := 0
		for {
			select {
			case <-bw.stopCh:
				return
			case <-ticker.C:
				key := fmt.Sprintf("%s-bg-%05d", bw.prefix, seq)
				seq++
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err := couchbase.CreateDocument(ctx, bw.agent, "_default", "_default", []byte(key), []byte(bw.val), 0, 0)
				cancel()
				if err != nil {
					bw.errCnt.Add(1)
					continue
				}
				bw.mu.Lock()
				bw.written = append(bw.written, key)
				bw.mu.Unlock()
			}
		}
	}()
	return bw
}

func (bw *backgroundWriter) stop(t *testing.T) []string {
	t.Helper()
	close(bw.stopCh)
	<-bw.doneCh
	if errs := bw.errCnt.Load(); errs > 0 {
		t.Fatalf("background writer %s had %d write errors", bw.prefix, errs)
	}
	bw.mu.Lock()
	defer bw.mu.Unlock()
	out := make([]string, len(bw.written))
	copy(out, bw.written)
	return out
}

func readCBMembershipDoc(metaAgent *gocbcore.Agent, groupName string) (map[string]couchbase.Instance, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	docID := []byte("_connector:cbgo:" + groupName + ":instance:members")
	res, err := couchbase.Get(ctx, metaAgent, "_default", "_default", docID)
	if err != nil {
		return nil, err
	}
	var members map[string]couchbase.Instance
	if err := json.Unmarshal(res.Value, &members); err != nil {
		return nil, err
	}
	return members, nil
}

func deployEventSink(t *testing.T, cs *kubernetes.Clientset, ns string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	runAsNonRoot := true
	runAsUser := int64(65532)
	readOnlyRootFS := true
	allowPrivEsc := false
	termGrace := int64(5)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:   cbSinkName,
			Labels: map[string]string{"app": cbSinkName},
		},
		Spec: corev1.PodSpec{
			TerminationGracePeriodSeconds: &termGrace,
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: &runAsNonRoot,
				RunAsUser:    &runAsUser,
				RunAsGroup:   &runAsUser,
			},
			Containers: []corev1.Container{
				{
					Name:            cbSinkName,
					Image:           testImage(),
					ImagePullPolicy: corev1.PullNever,
					Command:         []string{"./cb-node"},
					Env: []corev1.EnvVar{
						{Name: "NODE_ROLE", Value: "sink"},
						{Name: "CONTROL_PORT", Value: "8080"},
					},
					Ports: []corev1.ContainerPort{
						{Name: "http", ContainerPort: 8080},
					},
					ReadinessProbe: &corev1.Probe{
						ProbeHandler: corev1.ProbeHandler{
							HTTPGet: &corev1.HTTPGetAction{
								Path: "/healthz",
								Port: intstr.FromInt32(8080),
							},
						},
						InitialDelaySeconds: 1,
						PeriodSeconds:       1,
					},
					SecurityContext: &corev1.SecurityContext{
						AllowPrivilegeEscalation: &allowPrivEsc,
						ReadOnlyRootFilesystem:   &readOnlyRootFS,
						Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
					},
				},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(ns).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create event-sink pod: %v", err)
	}

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: cbSinkName},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": cbSinkName},
			Ports: []corev1.ServicePort{
				{Name: "http", Port: 8080, TargetPort: intstr.FromInt32(8080)},
			},
		},
	}
	if _, err := cs.CoreV1().Services(ns).Create(ctx, svc, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create event-sink service: %v", err)
	}

	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		pCtx, pCancel := context.WithTimeout(context.Background(), 5*time.Second)
		p, err := cs.CoreV1().Pods(ns).Get(pCtx, cbSinkName, metav1.GetOptions{})
		pCancel()
		if err == nil && isPodReady(p) {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatal("event-sink pod did not become ready in time")
}

func createCBMembershipConfigMap(
	t *testing.T,
	cs *kubernetes.Clientset,
	ns string,
	cbEnv *cbTestEnv,
	srcBucket string,
	metaBucket string,
	groupName string,
) {
	t.Helper()
	var hostLines strings.Builder
	for _, h := range cbEnv.hosts {
		hostLines.WriteString("  - ")
		hostLines.WriteString(h)
		hostLines.WriteByte('\n')
	}

	cfgYAML := fmt.Sprintf(`hosts:
%susername: %s
password: %s
bucketName: %s
scopeName: _default
collectionNames:
  - _default
debug: true
logging:
  level: info
api:
  disabled: false
  port: 8081
metadata:
  type: couchbase
  config:
    bucket: %s
    scope: _default
    collection: _default
checkpoint:
  type: auto
  interval: 1s
  autoReset: earliest
dcp:
  group:
    name: %s
    membership:
      type: couchbase
      rebalanceDelay: 1s
      assignmentStrategy: consistent
      config:
        expirySeconds: "60"
        heartbeatInterval: 2s
        heartbeatToleranceDuration: 4s
        monitorInterval: 2s
        watchInterval: 1s
        timeout: 10s
`, hostLines.String(), cbEnv.username, cbEnv.password, srcBucket, metaBucket, groupName)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := cs.CoreV1().ConfigMaps(ns).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: cbConfigMapName},
		Data:       map[string]string{"config.yml": cfgYAML},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create cb configMap: %v", err)
	}
}

func deployCBConsumerDeployment(
	t *testing.T,
	cs *kubernetes.Clientset,
	ns string,
	name string,
	replicas int32,
	rev string,
) {
	t.Helper()
	runAsNonRoot := true
	runAsUser := int64(65532)
	readOnlyRootFS := true
	allowPrivEsc := false
	termGrace := int64(15)
	maxSurge := intstr.FromInt32(1)
	maxUnavailable := intstr.FromInt32(0)

	sinkHost := fmt.Sprintf("%s.%s.svc.cluster.local:8080", cbSinkName, ns)
	labels := map[string]string{
		cbAppLabelKey:    cbAppLabelVal,
		cbDeployLabelKey: name,
	}

	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Strategy: appsv1.DeploymentStrategy{
				Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{
					MaxSurge:       &maxSurge,
					MaxUnavailable: &maxUnavailable,
				},
			},
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					cbAppLabelKey:    cbAppLabelVal,
					cbDeployLabelKey: name,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
				},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: &termGrace,
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot: &runAsNonRoot,
						RunAsUser:    &runAsUser,
						RunAsGroup:   &runAsUser,
					},
					Containers: []corev1.Container{
						{
							Name:            "cb-node",
							Image:           testImage(),
							ImagePullPolicy: corev1.PullNever,
							Command:         []string{"./cb-node"},
							Env: []corev1.EnvVar{
								{
									Name: "POD_NAME",
									ValueFrom: &corev1.EnvVarSource{
										FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
									},
								},
								{
									Name: "POD_IP",
									ValueFrom: &corev1.EnvVarSource{
										FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"},
									},
								},
								{Name: "DEPLOYMENT_REV", Value: rev},
								{Name: "EVENT_SINK_HOST", Value: sinkHost},
								{Name: "CONTROL_PORT", Value: "8080"},
								{Name: "DCP_API_PORT", Value: "8081"},
							},
							Ports: []corev1.ContainerPort{
								{Name: "control", ContainerPort: 8080},
								{Name: "dcp-api", ContainerPort: 8081},
							},
							VolumeMounts: []corev1.VolumeMount{
								{
									Name:      "dcp-config",
									MountPath: "/app/config.yml",
									SubPath:   "config.yml",
									ReadOnly:  true,
								},
							},
							ReadinessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/readyz",
										Port: intstr.FromInt32(8080),
									},
								},
								InitialDelaySeconds: 1,
								PeriodSeconds:       1,
								FailureThreshold:    3,
							},
							SecurityContext: &corev1.SecurityContext{
								AllowPrivilegeEscalation: &allowPrivEsc,
								ReadOnlyRootFilesystem:   &readOnlyRootFS,
								Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "dcp-config",
							VolumeSource: corev1.VolumeSource{
								ConfigMap: &corev1.ConfigMapVolumeSource{
									LocalObjectReference: corev1.LocalObjectReference{Name: cbConfigMapName},
								},
							},
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := cs.AppsV1().Deployments(ns).Create(ctx, dep, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create deployment %s: %v", name, err)
	}
}

func scaleCBDeployment(t *testing.T, cs *kubernetes.Clientset, ns, name string, replicas int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	scale, err := cs.AppsV1().Deployments(ns).GetScale(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get scale for %s: %v", name, err)
	}
	scale.Spec.Replicas = replicas
	if _, err := cs.AppsV1().Deployments(ns).UpdateScale(ctx, name, scale, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("scale %s to %d: %v", name, replicas, err)
	}
}

func rolloutUpdateCBDeploymentRev(t *testing.T, cs *kubernetes.Clientset, ns, name, newRev string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dep, err := cs.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get deployment %s: %v", name, err)
	}
	updated := false
	for i := range dep.Spec.Template.Spec.Containers[0].Env {
		if dep.Spec.Template.Spec.Containers[0].Env[i].Name == "DEPLOYMENT_REV" {
			dep.Spec.Template.Spec.Containers[0].Env[i].Value = newRev
			updated = true
			break
		}
	}
	if !updated {
		t.Fatalf("DEPLOYMENT_REV env var not found on deployment %s", name)
	}
	if _, err := cs.AppsV1().Deployments(ns).Update(ctx, dep, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update deployment %s rev=%s: %v", name, newRev, err)
	}
}

func queryCBPodState(ctx context.Context, cs *kubernetes.Clientset, ns, podName string) (*cbPodState, error) {
	raw, err := cs.CoreV1().Pods(ns).ProxyGet("http", podName, "8080", "/state", nil).DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	var st cbPodState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("decode /state from %s: %w", podName, err)
	}
	return &st, nil
}

func querySinkEvents(ctx context.Context, cs *kubernetes.Clientset, ns string) (*cbSinkSnapshot, error) {
	raw, err := cs.CoreV1().Pods(ns).ProxyGet("http", cbSinkName, "8080", "/events", nil).DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	var snap cbSinkSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("decode /events from %s: %w", cbSinkName, err)
	}
	return &snap, nil
}

func dumpCBClusterDiagnostics(t *testing.T, cs *kubernetes.Clientset, metaAgent *gocbcore.Agent, ns, groupName string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if members, err := readCBMembershipDoc(metaAgent, groupName); err == nil {
		t.Logf("DIAG couchbase membership doc count=%d members=%+v", len(members), members)
	} else {
		t.Logf("DIAG couchbase membership doc read error: %v", err)
	}

	pods, err := cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: cbAppLabelKey + "=" + cbAppLabelVal})
	if err != nil {
		t.Logf("DIAG list cb pods error: %v", err)
		return
	}
	tail := int64(40)
	for i := range pods.Items {
		p := &pods.Items[i]
		t.Logf("DIAG pod=%s phase=%s ready=%v ip=%s deleting=%v",
			p.Name, p.Status.Phase, isPodReady(p), p.Status.PodIP, p.DeletionTimestamp != nil)
		if st, sErr := queryCBPodState(ctx, cs, ns, p.Name); sErr == nil {
			t.Logf("DIAG pod=%s rev=%s ready=%v statusOK=%v vbCount=%d rebalances=%d/%d received=%d",
				p.Name, st.DeploymentRev, st.Ready, st.StatusOK, st.OwnedVBCount,
				st.RebalanceStarts, st.RebalanceEnds, st.ReceivedTotal)
		}
		if logs, lErr := cs.CoreV1().Pods(ns).GetLogs(p.Name, &corev1.PodLogOptions{TailLines: &tail}).DoRaw(ctx); lErr == nil {
			t.Logf("DIAG pod=%s logs:\n%s", p.Name, string(logs))
		}
	}
}

type cbConvergenceSpec struct {
	wantPods      int
	wantVBuckets  int
	wantRevCounts map[string]int
	forbidPods    []string
}

func checkCBClusterConverged(
	ctx context.Context,
	cs *kubernetes.Clientset,
	metaAgent *gocbcore.Agent,
	ns string,
	groupName string,
	spec cbConvergenceSpec,
) ([]string, string) {
	pods, err := cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: cbAppLabelKey + "=" + cbAppLabelVal})
	if err != nil {
		return nil, fmt.Sprintf("list pods: %v", err)
	}
	if len(pods.Items) != spec.wantPods {
		return nil, fmt.Sprintf("pod count=%d want=%d", len(pods.Items), spec.wantPods)
	}

	members, err := readCBMembershipDoc(metaAgent, groupName)
	if err != nil {
		return nil, fmt.Sprintf("read membership doc: %v", err)
	}
	if len(members) != spec.wantPods {
		return nil, fmt.Sprintf("couchbase membership doc count=%d want=%d", len(members), spec.wantPods)
	}
	for id, inst := range members {
		if inst.AssignmentStrategy != "consistent" {
			return nil, fmt.Sprintf("member %s strategy=%q want=consistent", id, inst.AssignmentStrategy)
		}
	}

	ownerByVB := make(map[uint16]string, spec.wantVBuckets)
	revCounts := make(map[string]int)
	podNames := make([]string, 0, len(pods.Items))

	for i := range pods.Items {
		p := &pods.Items[i]
		if slices.Contains(spec.forbidPods, p.Name) {
			return nil, fmt.Sprintf("forbidden pod %s still present", p.Name)
		}
		if !isPodReady(p) {
			return nil, fmt.Sprintf("pod %s not ready (phase=%s deleting=%v)", p.Name, p.Status.Phase, p.DeletionTimestamp != nil)
		}
		st, sErr := queryCBPodState(ctx, cs, ns, p.Name)
		if sErr != nil {
			return nil, fmt.Sprintf("query /state on %s: %v", p.Name, sErr)
		}
		if !st.Ready || !st.StatusOK {
			return nil, fmt.Sprintf("pod %s ready=%v statusOK=%v", p.Name, st.Ready, st.StatusOK)
		}
		if st.OwnedVBCount == 0 {
			return nil, fmt.Sprintf("pod %s owns 0 vBuckets", p.Name)
		}
		for _, vb := range st.OwnedVBuckets {
			if prev, dup := ownerByVB[vb]; dup {
				return nil, fmt.Sprintf("vBucket %d owned by both %s and %s", vb, prev, p.Name)
			}
			ownerByVB[vb] = p.Name
		}
		revCounts[st.DeploymentRev]++
		podNames = append(podNames, p.Name)
	}

	if len(ownerByVB) != spec.wantVBuckets {
		return nil, fmt.Sprintf("total owned vBuckets=%d want=%d", len(ownerByVB), spec.wantVBuckets)
	}
	for rev, wantCnt := range spec.wantRevCounts {
		if revCounts[rev] != wantCnt {
			return nil, fmt.Sprintf("rev %q pod count=%d want=%d (all=%v)", rev, revCounts[rev], wantCnt, revCounts)
		}
	}
	slices.Sort(podNames)
	return podNames, ""
}

func waitForCBClusterConvergence(
	t *testing.T,
	cs *kubernetes.Clientset,
	metaAgent *gocbcore.Agent,
	ns string,
	groupName string,
	spec cbConvergenceSpec,
	timeout time.Duration,
) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	lastReason := "not started"
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		pods, reason := checkCBClusterConverged(ctx, cs, metaAgent, ns, groupName, spec)
		cancel()
		if reason == "" {
			return pods
		}
		lastReason = reason
		time.Sleep(time.Second)
	}
	dumpCBClusterDiagnostics(t, cs, metaAgent, ns, groupName)
	t.Fatalf("timed out after %s waiting for couchbase membership convergence (%+v): %s", timeout, spec, lastReason)
	return nil
}

func waitForSinkKeys(
	t *testing.T,
	cs *kubernetes.Clientset,
	metaAgent *gocbcore.Agent,
	ns string,
	groupName string,
	wantKeys []string,
	wantRev string,
	timeout time.Duration,
) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastMissing int
	var lastSample string
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		snap, err := querySinkEvents(ctx, cs, ns)
		cancel()
		if err == nil {
			missing := 0
			sample := ""
			wrongRev := ""
			for _, k := range wantKeys {
				rec, ok := snap.Keys[k]
				if !ok {
					missing++
					if sample == "" {
						sample = k
					}
					continue
				}
				if wantRev != "" && rec.DeploymentRev != wantRev {
					wrongRev = fmt.Sprintf("key=%s gotRev=%q wantRev=%q", k, rec.DeploymentRev, wantRev)
				}
			}
			if missing == 0 && wrongRev == "" {
				return
			}
			lastMissing = missing
			if wrongRev != "" {
				lastSample = wrongRev
			} else {
				lastSample = sample
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	dumpCBClusterDiagnostics(t, cs, metaAgent, ns, groupName)
	t.Fatalf("timed out after %s waiting for %d keys in event-sink (missing=%d sample=%q)",
		timeout, len(wantKeys), lastMissing, lastSample)
}

func TestK8sIntegration_CouchbaseMembership(t *testing.T) {
	cs := newK8sClient(t)
	cbEnv := newCBTestEnv(t)

	suffix := time.Now().UnixNano() % 1_000_000
	srcBucket := fmt.Sprintf("k8s-cb-src-%d", suffix)
	metaBucket := fmt.Sprintf("k8s-cb-meta-%d", suffix)
	groupName := fmt.Sprintf("k8s-cb-grp-%d", suffix)

	cbEnv.createBucket(t, srcBucket, 100)
	cbEnv.createBucket(t, metaBucket, 100)

	srcAgent := cbEnv.connectAgent(t, srcBucket)
	metaAgent := cbEnv.connectAgent(t, metaBucket)

	snap, err := srcAgent.ConfigSnapshot()
	if err != nil {
		t.Fatalf("ConfigSnapshot for %s: %v", srcBucket, err)
	}
	expectedVBuckets, err := snap.NumVbuckets()
	if err != nil || expectedVBuckets <= 0 {
		t.Fatalf("NumVbuckets for %s: got %d, err=%v", srcBucket, expectedVBuckets, err)
	}

	ns := createTestNamespace(t, cs, "dcp-cb-mem")
	deployEventSink(t, cs, ns)
	createCBMembershipConfigMap(t, cs, ns, cbEnv, srcBucket, metaBucket, groupName)

	allExpectedKeys := make([]string, 0, 1024)

	// 1. Initial deployment: 2 replicas own all bucket vBuckets cleanly with zero overlap.
	deployCBConsumerDeployment(t, cs, ns, cbBlueDeployName, 2, "v1")
	pods := waitForCBClusterConvergence(t, cs, metaAgent, ns, groupName, cbConvergenceSpec{
		wantPods:      2,
		wantVBuckets:  expectedVBuckets,
		wantRevCounts: map[string]int{"v1": 2},
	}, 120*time.Second)
	t.Logf("initial 2-pod couchbase membership converged (vBuckets=%d): pods=%v", expectedVBuckets, pods)

	p1Keys := writeDocBatch(t, srcAgent, "p1", 0, 120, `{"phase":"initial"}`)
	allExpectedKeys = append(allExpectedKeys, p1Keys...)
	waitForSinkKeys(t, cs, metaAgent, ns, groupName, p1Keys, "v1", 60*time.Second)

	// 2. Scale UP: 2 -> 4 replicas under active writes.
	bwUp := startBackgroundWriter(srcAgent, "scaleup", `{"phase":"scaleup"}`)
	scaleCBDeployment(t, cs, ns, cbBlueDeployName, 4)
	pods = waitForCBClusterConvergence(t, cs, metaAgent, ns, groupName, cbConvergenceSpec{
		wantPods:      4,
		wantVBuckets:  expectedVBuckets,
		wantRevCounts: map[string]int{"v1": 4},
	}, 120*time.Second)
	upBgKeys := bwUp.stop(t)
	postUpKeys := writeDocBatch(t, srcAgent, "postup", 0, 60, `{"phase":"postup"}`)
	allExpectedKeys = append(allExpectedKeys, upBgKeys...)
	allExpectedKeys = append(allExpectedKeys, postUpKeys...)
	waitForSinkKeys(t, cs, metaAgent, ns, groupName, append(upBgKeys, postUpKeys...), "", 60*time.Second)
	t.Logf("scale-up 2->4 converged with zero data loss (bg=%d, pods=%v)", len(upBgKeys), pods)

	// 3. Graceful pod restart (SIGTERM deregister + ReplicaSet replacement) under active writes.
	victimGraceful := pods[0]
	bwGraceful := startBackgroundWriter(srcAgent, "graceful", `{"phase":"graceful"}`)
	delCtx, delCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := cs.CoreV1().Pods(ns).Delete(delCtx, victimGraceful, metav1.DeleteOptions{}); err != nil {
		delCancel()
		t.Fatalf("graceful delete pod %s: %v", victimGraceful, err)
	}
	delCancel()
	pods = waitForCBClusterConvergence(t, cs, metaAgent, ns, groupName, cbConvergenceSpec{
		wantPods:      4,
		wantVBuckets:  expectedVBuckets,
		wantRevCounts: map[string]int{"v1": 4},
		forbidPods:    []string{victimGraceful},
	}, 120*time.Second)
	gracefulBgKeys := bwGraceful.stop(t)
	postGracefulKeys := writeDocBatch(t, srcAgent, "postgraceful", 0, 60, `{"phase":"postgraceful"}`)
	allExpectedKeys = append(allExpectedKeys, gracefulBgKeys...)
	allExpectedKeys = append(allExpectedKeys, postGracefulKeys...)
	waitForSinkKeys(t, cs, metaAgent, ns, groupName, append(gracefulBgKeys, postGracefulKeys...), "", 60*time.Second)
	t.Logf("graceful restart of %s converged with zero data loss (bg=%d, pods=%v)", victimGraceful, len(gracefulBgKeys), pods)

	// 4. Hard pod crash (GracePeriodSeconds=0, SIGKILL without deregister -> heartbeat expiry + dead pruning).
	victimCrash := pods[0]
	bwCrash := startBackgroundWriter(srcAgent, "crash", `{"phase":"crash"}`)
	zeroGrace := int64(0)
	crashCtx, crashCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := cs.CoreV1().Pods(ns).Delete(crashCtx, victimCrash, metav1.DeleteOptions{
		GracePeriodSeconds: &zeroGrace,
	}); err != nil {
		crashCancel()
		t.Fatalf("force-delete pod %s: %v", victimCrash, err)
	}
	crashCancel()
	pods = waitForCBClusterConvergence(t, cs, metaAgent, ns, groupName, cbConvergenceSpec{
		wantPods:      4,
		wantVBuckets:  expectedVBuckets,
		wantRevCounts: map[string]int{"v1": 4},
		forbidPods:    []string{victimCrash},
	}, 120*time.Second)
	crashBgKeys := bwCrash.stop(t)
	postCrashKeys := writeDocBatch(t, srcAgent, "postcrash", 0, 60, `{"phase":"postcrash"}`)
	allExpectedKeys = append(allExpectedKeys, crashBgKeys...)
	allExpectedKeys = append(allExpectedKeys, postCrashKeys...)
	waitForSinkKeys(t, cs, metaAgent, ns, groupName, append(crashBgKeys, postCrashKeys...), "", 60*time.Second)
	t.Logf("hard crash of %s pruned & recovered with zero data loss (bg=%d, pods=%v)", victimCrash, len(crashBgKeys), pods)

	// 5. Scale DOWN: 4 -> 2 replicas under active writes.
	bwDown := startBackgroundWriter(srcAgent, "scaledown", `{"phase":"scaledown"}`)
	scaleCBDeployment(t, cs, ns, cbBlueDeployName, 2)
	pods = waitForCBClusterConvergence(t, cs, metaAgent, ns, groupName, cbConvergenceSpec{
		wantPods:      2,
		wantVBuckets:  expectedVBuckets,
		wantRevCounts: map[string]int{"v1": 2},
	}, 120*time.Second)
	downBgKeys := bwDown.stop(t)
	postDownKeys := writeDocBatch(t, srcAgent, "postdown", 0, 60, `{"phase":"postdown"}`)
	allExpectedKeys = append(allExpectedKeys, downBgKeys...)
	allExpectedKeys = append(allExpectedKeys, postDownKeys...)
	waitForSinkKeys(t, cs, metaAgent, ns, groupName, append(downBgKeys, postDownKeys...), "", 60*time.Second)
	t.Logf("scale-down 4->2 converged with zero data loss (bg=%d, pods=%v)", len(downBgKeys), pods)

	// 6. Rolling update deployment (DEPLOYMENT_REV v1 -> v2, MaxSurge=1 MaxUnavailable=0) under active writes.
	bwRollout := startBackgroundWriter(srcAgent, "rollout", `{"phase":"rollout"}`)
	rolloutUpdateCBDeploymentRev(t, cs, ns, cbBlueDeployName, "v2")
	pods = waitForCBClusterConvergence(t, cs, metaAgent, ns, groupName, cbConvergenceSpec{
		wantPods:      2,
		wantVBuckets:  expectedVBuckets,
		wantRevCounts: map[string]int{"v2": 2},
	}, 150*time.Second)
	rolloutBgKeys := bwRollout.stop(t)
	postRolloutKeys := writeDocBatch(t, srcAgent, "postrollout", 0, 60, `{"phase":"postrollout"}`)
	allExpectedKeys = append(allExpectedKeys, rolloutBgKeys...)
	allExpectedKeys = append(allExpectedKeys, postRolloutKeys...)
	waitForSinkKeys(t, cs, metaAgent, ns, groupName, rolloutBgKeys, "", 60*time.Second)
	waitForSinkKeys(t, cs, metaAgent, ns, groupName, postRolloutKeys, "v2", 60*time.Second)
	t.Logf("rolling update v1->v2 converged with zero data loss (bg=%d, pods=%v)", len(rolloutBgKeys), pods)

	// 7. New Deployment Blue/Green cutover: deploy dcp-cb-green (2 replicas) sharing the same group,
	// verify 4-pod coexistence across both Deployments, then delete old dcp-cb Deployment and verify 2-pod handoff.
	bwBG := startBackgroundWriter(srcAgent, "bluegreen", `{"phase":"bluegreen"}`)
	deployCBConsumerDeployment(t, cs, ns, cbGreenDeployName, 2, "green")
	coexistPods := waitForCBClusterConvergence(t, cs, metaAgent, ns, groupName, cbConvergenceSpec{
		wantPods:      4,
		wantVBuckets:  expectedVBuckets,
		wantRevCounts: map[string]int{"v2": 2, "green": 2},
	}, 120*time.Second)
	t.Logf("new deployment blue+green coexistence converged: pods=%v", coexistPods)

	delDepCtx, delDepCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := cs.AppsV1().Deployments(ns).Delete(delDepCtx, cbBlueDeployName, metav1.DeleteOptions{}); err != nil {
		delDepCancel()
		t.Fatalf("delete old blue deployment %s: %v", cbBlueDeployName, err)
	}
	delDepCancel()
	greenPods := waitForCBClusterConvergence(t, cs, metaAgent, ns, groupName, cbConvergenceSpec{
		wantPods:      2,
		wantVBuckets:  expectedVBuckets,
		wantRevCounts: map[string]int{"green": 2},
	}, 120*time.Second)
	bgKeys := bwBG.stop(t)
	postGreenKeys := writeDocBatch(t, srcAgent, "postgreen", 0, 60, `{"phase":"postgreen"}`)
	allExpectedKeys = append(allExpectedKeys, bgKeys...)
	allExpectedKeys = append(allExpectedKeys, postGreenKeys...)
	waitForSinkKeys(t, cs, metaAgent, ns, groupName, postGreenKeys, "green", 60*time.Second)

	// Final end-to-end invariant: EVERY key written across all 7 lifecycle phases is present in event-sink.
	waitForSinkKeys(t, cs, metaAgent, ns, groupName, allExpectedKeys, "", 60*time.Second)
	t.Logf("blue/green cutover converged (greenPods=%v); verified all %d keys across all lifecycle transitions",
		greenPods, len(allExpectedKeys))
}
