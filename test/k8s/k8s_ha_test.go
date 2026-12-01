//go:build k8s_integration

package k8s

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/models"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	defaultHAImage     = "go-dcp-k8s-ha-test:local"
	defaultExpectedRPC = 8081
	leaseLockName      = "dcp-ha-lock"
	deploymentName     = "dcp-ha"
	appLabelKey        = "app"
	appLabelVal        = "dcp-ha"
)

type podNodeState struct {
	PodName            string   `json:"podName"`
	PodIP              string   `json:"podIP"`
	MemberID           string   `json:"memberID"`
	AssignmentStrategy string   `json:"assignmentStrategy"`
	Services           []string `json:"services"`
	MemberIDs          []string `json:"memberIDs"`
	Epoch              uint64   `json:"epoch"`
	RPCPort            int      `json:"rpcPort"`
	MemberNumber       int      `json:"memberNumber"`
	TotalMembers       int      `json:"totalMembers"`
	RPCTLSEnabled      bool     `json:"rpcTLSEnabled"`
}

func newK8sClient(t *testing.T) *kubernetes.Clientset {
	t.Helper()
	requireCluster := strings.EqualFold(os.Getenv("K8S_REQUIRE_CLUSTER"), "true")

	kubeconfig := os.Getenv("KUBECONFIG")
	if kubeconfig == "" {
		if home, err := os.UserHomeDir(); err == nil {
			candidate := filepath.Join(home, ".kube", "config")
			if _, statErr := os.Stat(candidate); statErr == nil {
				kubeconfig = candidate
			}
		}
	}
	if kubeconfig == "" {
		if requireCluster {
			t.Fatal("K8S_REQUIRE_CLUSTER=true but no KUBECONFIG or ~/.kube/config found")
		}
		t.Skip("skipping kind kubernetesHa integration test: no kubeconfig available")
	}

	restCfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		if requireCluster {
			t.Fatalf("failed to load kubeconfig %q: %v", kubeconfig, err)
		}
		t.Skipf("skipping kind kubernetesHa integration test: cannot load kubeconfig: %v", err)
	}
	restCfg.Timeout = 15 * time.Second

	cs, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("failed to create kubernetes clientset: %v", err)
	}
	if _, err := cs.Discovery().ServerVersion(); err != nil {
		if requireCluster {
			t.Fatalf("kubernetes cluster unreachable: %v", err)
		}
		t.Skipf("skipping kind kubernetesHa integration test: cluster unreachable: %v", err)
	}
	return cs
}

func testImage() string {
	if img := strings.TrimSpace(os.Getenv("K8S_HA_IMAGE")); img != "" {
		return img
	}
	return defaultHAImage
}

func createTestNamespace(t *testing.T, cs *kubernetes.Clientset, prefix string) string {
	t.Helper()
	ns := fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano()%1_000_000_000)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: ns},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create namespace %s: %v", ns, err)
	}
	t.Cleanup(func() {
		delCtx, delCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer delCancel()
		_ = cs.CoreV1().Namespaces().Delete(delCtx, ns, metav1.DeleteOptions{})
	})

	if _, err := cs.CoreV1().ServiceAccounts(ns).Create(ctx, &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: "dcp-sa"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create serviceAccount: %v", err)
	}

	if _, err := cs.RbacV1().Roles(ns).Create(ctx, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "dcp-role"},
		Rules: []rbacv1.PolicyRule{
			{
				APIGroups: []string{"coordination.k8s.io"},
				Resources: []string{"leases"},
				Verbs:     []string{"get", "create", "update"},
			},
			{
				APIGroups: []string{""},
				Resources: []string{"pods"},
				Verbs:     []string{"get", "patch"},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create role: %v", err)
	}

	if _, err := cs.RbacV1().RoleBindings(ns).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "dcp-role-binding"},
		Subjects: []rbacv1.Subject{
			{Kind: "ServiceAccount", Name: "dcp-sa", Namespace: ns},
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: "rbac.authorization.k8s.io",
			Kind:     "Role",
			Name:     "dcp-role",
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create roleBinding: %v", err)
	}

	return ns
}

func createMTLSSecret(t *testing.T, cs *kubernetes.Clientset, ns, serverName string) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "go-dcp-ha-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: serverName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{serverName},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}

	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := cs.CoreV1().Secrets(ns).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "dcp-rpc-tls"},
		Data: map[string][]byte{
			"ca.crt":  caPEM,
			"tls.crt": leafPEM,
			"tls.key": keyPEM,
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create tls secret: %v", err)
	}
}

func deployHACluster(t *testing.T, cs *kubernetes.Clientset, ns string, replicas int32, useMTLS bool) {
	t.Helper()
	serverName := fmt.Sprintf("dcp-ha.%s.svc.cluster.local", ns)

	tlsSection := ""
	if useMTLS {
		createMTLSSecret(t, cs, ns, serverName)
		tlsSection = fmt.Sprintf(`    tls:
      enabled: true
      certPath: /etc/dcp/tls/tls.crt
      keyPath: /etc/dcp/tls/tls.key
      caPath: /etc/dcp/tls/ca.crt
      serverName: %s
      clientAuth: true
`, serverName)
	}

	// Intentionally omit leaderElection.rpc.port so ApplyDefaults() exercises default port 8081.
	cfgYAML := fmt.Sprintf(`logging:
  level: debug
dcp:
  group:
    name: k8s-ha-it
    membership:
      type: kubernetesHa
      rebalanceDelay: 1s
leaderElection:
  enabled: true
  type: kubernetes
  rpc:
%s  config:
    leaseLockName: %s
    leaseLockNamespace: %s
    leaseDuration: 6s
    renewDeadline: 4s
    retryPeriod: 1s
`, tlsSection, leaseLockName, ns)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := cs.CoreV1().ConfigMaps(ns).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "dcp-config"},
		Data:       map[string]string{"config.yml": cfgYAML},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create configMap: %v", err)
	}

	volumeMounts := []corev1.VolumeMount{
		{
			Name:      "dcp-config",
			MountPath: "/app/config.yml",
			SubPath:   "config.yml",
			ReadOnly:  true,
		},
	}
	volumes := []corev1.Volume{
		{
			Name: "dcp-config",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "dcp-config"},
				},
			},
		},
	}
	if useMTLS {
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      "dcp-rpc-tls",
			MountPath: "/etc/dcp/tls",
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "dcp-rpc-tls",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: "dcp-rpc-tls"},
			},
		})
	}

	runAsNonRoot := true
	runAsUser := int64(65532)
	readOnlyRootFS := true
	allowPrivEsc := false
	termGrace := int64(5)

	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:   deploymentName,
			Labels: map[string]string{appLabelKey: appLabelVal},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{appLabelKey: appLabelVal},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{appLabelKey: appLabelVal},
				},
				Spec: corev1.PodSpec{
					ServiceAccountName:            "dcp-sa",
					TerminationGracePeriodSeconds: &termGrace,
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot: &runAsNonRoot,
						RunAsUser:    &runAsUser,
						RunAsGroup:   &runAsUser,
					},
					Containers: []corev1.Container{
						{
							Name:            "ha-node",
							Image:           testImage(),
							ImagePullPolicy: corev1.PullNever,
							Env: []corev1.EnvVar{
								{
									Name: "POD_NAME",
									ValueFrom: &corev1.EnvVarSource{
										FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
									},
								},
								{
									Name: "POD_NAMESPACE",
									ValueFrom: &corev1.EnvVarSource{
										FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
									},
								},
								{
									Name: "POD_IP",
									ValueFrom: &corev1.EnvVarSource{
										FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"},
									},
								},
							},
							Ports: []corev1.ContainerPort{
								{Name: "rpc", ContainerPort: defaultExpectedRPC},
								{Name: "http", ContainerPort: 8080},
							},
							VolumeMounts: volumeMounts,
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
					Volumes: volumes,
				},
			},
		},
	}

	if _, err := cs.AppsV1().Deployments(ns).Create(ctx, dep, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create deployment: %v", err)
	}
}

func scaleDeployment(t *testing.T, cs *kubernetes.Clientset, ns string, replicas int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	scale, err := cs.AppsV1().Deployments(ns).GetScale(ctx, deploymentName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get deployment scale: %v", err)
	}
	scale.Spec.Replicas = replicas
	if _, err := cs.AppsV1().Deployments(ns).UpdateScale(ctx, deploymentName, scale, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("scale deployment to %d: %v", replicas, err)
	}
}

func isPodReady(p *corev1.Pod) bool {
	if p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, cond := range p.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func queryPodState(ctx context.Context, cs *kubernetes.Clientset, ns, podName string) (*podNodeState, error) {
	raw, err := cs.CoreV1().Pods(ns).ProxyGet("http", podName, "8080", "/state", nil).DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	var st podNodeState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("decode /state from %s: %w (raw=%q)", podName, err, string(raw))
	}
	return &st, nil
}

func dumpClusterDiagnostics(t *testing.T, cs *kubernetes.Clientset, ns string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if lease, err := cs.CoordinationV1().Leases(ns).Get(ctx, leaseLockName, metav1.GetOptions{}); err == nil {
		holder := ""
		if lease.Spec.HolderIdentity != nil {
			holder = *lease.Spec.HolderIdentity
		}
		t.Logf("DIAG lease %s holder=%q transitions=%v", leaseLockName, holder, lease.Spec.LeaseTransitions)
	} else {
		t.Logf("DIAG lease get error: %v", err)
	}

	pods, err := cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: appLabelKey + "=" + appLabelVal})
	if err != nil {
		t.Logf("DIAG list pods error: %v", err)
		return
	}
	tail := int64(40)
	for i := range pods.Items {
		p := &pods.Items[i]
		t.Logf("DIAG pod=%s phase=%s ready=%v ip=%s labels=%v deleting=%v",
			p.Name, p.Status.Phase, isPodReady(p), p.Status.PodIP, p.Labels, p.DeletionTimestamp != nil)
		if st, sErr := queryPodState(ctx, cs, ns, p.Name); sErr == nil {
			t.Logf("DIAG pod=%s /state=%+v", p.Name, *st)
		}
		if logs, lErr := cs.CoreV1().Pods(ns).GetLogs(p.Name, &corev1.PodLogOptions{TailLines: &tail}).DoRaw(ctx); lErr == nil {
			t.Logf("DIAG pod=%s logs:\n%s", p.Name, string(logs))
		}
	}
}

func checkHAConverged(
	ctx context.Context,
	cs *kubernetes.Clientset,
	ns string,
	wantReplicas int,
	wantTLS bool,
	forbidLeader string,
) (leaderName string, reason string) {
	pods, err := cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: appLabelKey + "=" + appLabelVal})
	if err != nil {
		return "", fmt.Sprintf("list pods: %v", err)
	}
	if len(pods.Items) != wantReplicas {
		return "", fmt.Sprintf("pod count=%d want=%d", len(pods.Items), wantReplicas)
	}

	lease, err := cs.CoordinationV1().Leases(ns).Get(ctx, leaseLockName, metav1.GetOptions{})
	if err != nil || lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity == "" {
		return "", fmt.Sprintf("lease not ready: err=%v", err)
	}
	holderID, err := models.ParseIdentityFromStr(*lease.Spec.HolderIdentity)
	if err != nil {
		return "", fmt.Sprintf("parse lease holder %q: %v", *lease.Spec.HolderIdentity, err)
	}
	if forbidLeader != "" && holderID.Name == forbidLeader {
		return "", fmt.Sprintf("lease still held by old leader %s", forbidLeader)
	}

	var (
		leaders   []string
		followers []string
		seenNums  = make(map[int]string, wantReplicas)
		states    = make(map[string]*podNodeState, wantReplicas)
	)

	for i := range pods.Items {
		p := &pods.Items[i]
		if !isPodReady(p) {
			return "", fmt.Sprintf("pod %s not ready (phase=%s deleting=%v)", p.Name, p.Status.Phase, p.DeletionTimestamp != nil)
		}
		switch p.Labels["role"] {
		case "leader":
			leaders = append(leaders, p.Name)
		case "follower":
			followers = append(followers, p.Name)
		default:
			return "", fmt.Sprintf("pod %s missing role label (labels=%v)", p.Name, p.Labels)
		}

		st, sErr := queryPodState(ctx, cs, ns, p.Name)
		if sErr != nil {
			return "", fmt.Sprintf("query /state on %s: %v", p.Name, sErr)
		}
		if st.RPCPort != defaultExpectedRPC {
			return "", fmt.Sprintf("pod %s rpcPort=%d want=%d", p.Name, st.RPCPort, defaultExpectedRPC)
		}
		if st.RPCTLSEnabled != wantTLS {
			return "", fmt.Sprintf("pod %s rpcTLSEnabled=%v want=%v", p.Name, st.RPCTLSEnabled, wantTLS)
		}
		if st.TotalMembers != wantReplicas || st.MemberNumber < 1 || st.MemberNumber > wantReplicas {
			return "", fmt.Sprintf("pod %s membership=%d/%d want 1..%d/%d", p.Name, st.MemberNumber, st.TotalMembers, wantReplicas, wantReplicas)
		}
		wantLabel := fmt.Sprintf("%d_%d", st.MemberNumber, st.TotalMembers)
		if p.Labels["member"] != wantLabel {
			return "", fmt.Sprintf("pod %s member label=%q want=%q", p.Name, p.Labels["member"], wantLabel)
		}
		if prev, dup := seenNums[st.MemberNumber]; dup {
			return "", fmt.Sprintf("duplicate memberNumber %d on %s and %s", st.MemberNumber, prev, p.Name)
		}
		seenNums[st.MemberNumber] = p.Name
		states[p.Name] = st
	}

	if len(leaders) != 1 || leaders[0] != holderID.Name {
		return "", fmt.Sprintf("leaders=%v leaseHolder=%s", leaders, holderID.Name)
	}
	if len(followers) != wantReplicas-1 {
		return "", fmt.Sprintf("followers=%v want=%d", followers, wantReplicas-1)
	}
	if len(seenNums) != wantReplicas {
		return "", fmt.Sprintf("seen member numbers=%v want %d", seenNums, wantReplicas)
	}

	leaderState := states[leaders[0]]
	if leaderState.MemberNumber != 1 {
		return "", fmt.Sprintf("leader %s memberNumber=%d want=1", leaders[0], leaderState.MemberNumber)
	}
	if len(leaderState.Services) != len(followers) {
		return "", fmt.Sprintf("leader %s registered services=%v want followers=%v", leaders[0], leaderState.Services, followers)
	}
	for _, f := range followers {
		if !slices.Contains(leaderState.Services, f) {
			return "", fmt.Sprintf("leader %s services=%v missing follower %s", leaders[0], leaderState.Services, f)
		}
	}

	wantMemberIDs := make([]string, 0, wantReplicas)
	for name := range states {
		wantMemberIDs = append(wantMemberIDs, name)
	}
	slices.Sort(wantMemberIDs)
	wantEpoch := leaderState.Epoch
	if wantEpoch == 0 {
		return "", fmt.Sprintf("leader %s reported zero topology epoch", leaders[0])
	}
	for name, st := range states {
		if st.AssignmentStrategy != "consistent" {
			return "", fmt.Sprintf("pod %s assignmentStrategy=%q want=consistent", name, st.AssignmentStrategy)
		}
		if st.MemberID != name {
			return "", fmt.Sprintf("pod %s memberID=%q want=%q", name, st.MemberID, name)
		}
		if !slices.Equal(st.MemberIDs, wantMemberIDs) {
			return "", fmt.Sprintf("pod %s memberIDs=%v want=%v", name, st.MemberIDs, wantMemberIDs)
		}
		if st.Epoch != wantEpoch {
			return "", fmt.Sprintf("pod %s epoch=%d want=%d", name, st.Epoch, wantEpoch)
		}
	}

	return leaders[0], ""
}

func waitForHAConvergence(
	t *testing.T,
	cs *kubernetes.Clientset,
	ns string,
	wantReplicas int,
	wantTLS bool,
	forbidLeader string,
	timeout time.Duration,
) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	lastReason := "not started"
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		leader, reason := checkHAConverged(ctx, cs, ns, wantReplicas, wantTLS, forbidLeader)
		cancel()
		if reason == "" {
			return leader
		}
		lastReason = reason
		time.Sleep(time.Second)
	}
	dumpClusterDiagnostics(t, cs, ns)
	t.Fatalf("timed out after %s waiting for kubernetesHa convergence (replicas=%d tls=%v): %s",
		timeout, wantReplicas, wantTLS, lastReason)
	return ""
}

func TestK8sIntegration_KubernetesHA_GRPCBidiRPC(t *testing.T) {
	cs := newK8sClient(t)

	t.Run("plaintext_default_port_8081_failover_and_scaling", func(t *testing.T) {
		ns := createTestNamespace(t, cs, "dcp-ha-plain")
		deployHACluster(t, cs, ns, 3, false)

		leader1 := waitForHAConvergence(t, cs, ns, 3, false, "", 90*time.Second)
		t.Logf("initial plaintext HA converged with leader=%s (3 replicas, port=8081)", leader1)

		// Delete leader pod and verify Lease failover + gRPC bidi re-registration + rebalance.
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		err := cs.CoreV1().Pods(ns).Delete(ctx, leader1, metav1.DeleteOptions{})
		cancel()
		if err != nil {
			t.Fatalf("delete leader pod %s: %v", leader1, err)
		}

		leader2 := waitForHAConvergence(t, cs, ns, 3, false, leader1, 90*time.Second)
		t.Logf("post-failover plaintext HA converged with new leader=%s", leader2)

		// Scale down 3 -> 2 and verify departed follower is evicted and 1_2 / 2_2 broadcast over gRPC bidi stream.
		scaleDeployment(t, cs, ns, 2)
		leader3 := waitForHAConvergence(t, cs, ns, 2, false, "", 90*time.Second)
		t.Logf("scaled-down plaintext HA converged with leader=%s (2 replicas)", leader3)

		// Scale back up 2 -> 3 and verify new pod registers and receives 1_3 / 2_3 / 3_3.
		scaleDeployment(t, cs, ns, 3)
		leader4 := waitForHAConvergence(t, cs, ns, 3, false, "", 90*time.Second)
		t.Logf("scaled-up plaintext HA converged with leader=%s (3 replicas)", leader4)
	})

	t.Run("mtls_default_port_8081_and_leader_failover", func(t *testing.T) {
		ns := createTestNamespace(t, cs, "dcp-ha-mtls")
		deployHACluster(t, cs, ns, 3, true)

		leader1 := waitForHAConvergence(t, cs, ns, 3, true, "", 90*time.Second)
		t.Logf("initial mTLS HA converged with leader=%s (3 replicas, port=8081)", leader1)

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		err := cs.CoreV1().Pods(ns).Delete(ctx, leader1, metav1.DeleteOptions{})
		cancel()
		if err != nil {
			t.Fatalf("delete mTLS leader pod %s: %v", leader1, err)
		}

		leader2 := waitForHAConvergence(t, cs, ns, 3, true, leader1, 90*time.Second)
		t.Logf("post-failover mTLS HA converged with new leader=%s", leader2)
	})
}
