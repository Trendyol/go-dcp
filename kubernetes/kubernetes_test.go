package kubernetes

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/models"
	"github.com/asaskevich/EventBus"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	v1 "k8s.io/client-go/kubernetes/typed/coordination/v1"
)

func TestGetNamespace(t *testing.T) {
	t.Run("from env", func(t *testing.T) {
		t.Setenv("POD_NAMESPACE", "custom-ns")
		if got := getNamespace(); got != "custom-ns" {
			t.Fatalf("getNamespace() = %q, want custom-ns", got)
		}
	})

	t.Run("default fallback", func(t *testing.T) {
		t.Setenv("POD_NAMESPACE", "")
		if got := getNamespace(); got != DefaultNamespace {
			t.Fatalf("getNamespace() = %q, want %q", got, DefaultNamespace)
		}
	})
}

func TestClient_SetIdentityAndLabels(t *testing.T) {
	hostname, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("POD_IP env sets identity without API call", func(t *testing.T) {
		t.Setenv("POD_IP", "10.1.2.3")
		cs := fake.NewSimpleClientset(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: hostname, Namespace: "ns1"},
		})
		c := &client{clientSet: cs, namespace: "ns1"}
		c.setIdentity()

		id := c.GetIdentity()
		if id.IP != "10.1.2.3" || id.Name != hostname || c.CoordinationV1() == nil {
			t.Fatalf("unexpected identity or client: %+v", id)
		}

		c.AddLabel("role", "leader")
		c.RemoveLabel("role")

		missing := &client{
			clientSet:  fake.NewSimpleClientset(),
			namespace:  "ns1",
			myIdentity: &models.Identity{Name: "missing-pod"},
		}
		missing.AddLabel("role", "leader")
		missing.RemoveLabel("role")
	})

	t.Run("fetches pod IP from k8s API", func(t *testing.T) {
		t.Setenv("POD_IP", "")
		cs := fake.NewSimpleClientset(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: hostname, Namespace: "ns1"},
			Status:     corev1.PodStatus{PodIP: "10.9.9.9"},
		})
		c := &client{clientSet: cs, namespace: "ns1", podRetryInterval: time.Millisecond}
		c.setIdentity()
		if got := c.GetIdentity().IP; got != "10.9.9.9" {
			t.Fatalf("IP = %q, want 10.9.9.9", got)
		}
	})
}

func TestClient_SetIdentityPanics(t *testing.T) {
	hostname, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("panics when pod IP stays empty after retries", func(t *testing.T) {
		t.Setenv("POD_IP", "")
		cs := fake.NewSimpleClientset(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: hostname, Namespace: "ns1"},
		})
		c := &client{clientSet: cs, namespace: "ns1", podRetryInterval: time.Millisecond}
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic after empty pod IP retries")
			}
		}()
		c.setIdentity()
	})

	t.Run("panics when pod lookup fails", func(t *testing.T) {
		t.Setenv("POD_IP", "")
		c := &client{clientSet: fake.NewSimpleClientset(), namespace: "ns1", podRetryInterval: time.Millisecond}
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on missing pod")
			}
		}()
		c.setIdentity()
	})
}

func TestHaMembership(t *testing.T) {
	bus := EventBus.New()
	ham := NewHaMembership(&config.Dcp{}, bus)

	gotCh := make(chan *membership.Model, 1)
	go func() {
		gotCh <- ham.GetInfo()
	}()

	time.Sleep(15 * time.Millisecond)
	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 2})

	select {
	case m := <-gotCh:
		if m.MemberNumber != 1 || m.TotalMembers != 2 {
			t.Fatalf("unexpected model: %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for HaMembership GetInfo")
	}

	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 30 {
				if ham.GetInfo() == nil {
					t.Error("expected non-nil info")
				}
			}
		}()
	}
	for i := range 10 {
		bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: i + 1})
	}
	bus.WaitAsync()
	wg.Wait()

	ham.Close()
	ham.Close() // exercises unsubscribe error log
}

func TestStatefulSetMembership(t *testing.T) {
	orig := hostnameFunc
	t.Cleanup(func() { hostnameFunc = orig })

	hostnameFunc = func() (string, error) { return "my-dcp-app-2", nil }
	cfg := &config.Dcp{}
	cfg.Dcp.Group.Membership.TotalMembers = 4

	sm := NewStatefulSetMembership(cfg)
	info := sm.GetInfo()
	if info.MemberNumber != 3 || info.TotalMembers != 4 {
		t.Fatalf("unexpected statefulset info: %+v", info)
	}
	sm.Close()

	panicCases := []struct {
		name     string
		fn       func() (string, error)
		totalMem int
	}{
		{"hostname error", func() (string, error) { return "", errors.New("boom") }, 4},
		{"no hyphen", func() (string, error) { return "invalidhost", nil }, 4},
		{"non numeric ordinal", func() (string, error) { return "app-abc", nil }, 4},
		{"memberNumber exceeds totalMembers", func() (string, error) { return "app-5", nil }, 3},
	}

	for _, tc := range panicCases {
		t.Run(tc.name, func(t *testing.T) {
			hostnameFunc = tc.fn
			c := &config.Dcp{}
			c.Dcp.Group.Membership.TotalMembers = tc.totalMem
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("expected panic for %s", tc.name)
				}
			}()
			NewStatefulSetMembership(c)
		})
	}
}

type fakeK8sClient struct {
	cs         *fake.Clientset
	id         *models.Identity
	mu         sync.Mutex
	labels     map[string]string
	onAddLabel func(key, value string)
}

func (f *fakeK8sClient) CoordinationV1() v1.CoordinationV1Interface { return f.cs.CoordinationV1() }
func (f *fakeK8sClient) GetIdentity() *models.Identity              { return f.id }

func (f *fakeK8sClient) AddLabel(key, value string) {
	if f.onAddLabel != nil {
		f.onAddLabel(key, value)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.labels[key] = value
}

func (f *fakeK8sClient) RemoveLabel(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.labels, key)
}

type fakeLeaderHandler struct {
	becameLeader   chan struct{}
	resignedLeader chan struct{}
	becameFollower chan *models.Identity
	followerCount  atomic.Int32
}

func (h *fakeLeaderHandler) OnBecomeLeader() {
	select {
	case h.becameLeader <- struct{}{}:
	default:
	}
}

func (h *fakeLeaderHandler) OnResignLeader() {
	select {
	case h.resignedLeader <- struct{}{}:
	default:
	}
}

func (h *fakeLeaderHandler) OnBecomeFollower(id *models.Identity) {
	h.followerCount.Add(1)
	select {
	case h.becameFollower <- id:
	default:
	}
}

func TestLeaderElector_RunAndMembershipLabel(t *testing.T) {
	myID := &models.Identity{IP: "10.0.0.1", Name: "pod-0", ClusterJoinTime: 1}
	fc := &fakeK8sClient{
		cs:     fake.NewSimpleClientset(),
		id:     myID,
		labels: map[string]string{},
	}
	handler := &fakeLeaderHandler{
		becameLeader:   make(chan struct{}, 1),
		resignedLeader: make(chan struct{}, 1),
		becameFollower: make(chan *models.Identity, 1),
	}
	cfg := &config.Dcp{
		LeaderElection: config.LeaderElection{
			Config: map[string]string{
				config.KubernetesLeaderElectorLeaseLockNameConfig:      "test-lease",
				config.KubernetesLeaderElectorLeaseLockNamespaceConfig: "default",
				config.KubernetesLeaderElectorLeaseDurationConfig:      "300ms",
				config.KubernetesLeaderElectorRenewDeadlineConfig:      "200ms",
				config.KubernetesLeaderElectorRetryPeriodConfig:        "50ms",
			},
		},
	}

	bus := EventBus.New()
	le := NewLeaderElector(fc, cfg, myID, handler, bus)

	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 2})
	bus.WaitAsync()

	deadline := time.Now().Add(time.Second)
	var memberLabel string
	for time.Now().Before(deadline) {
		fc.mu.Lock()
		memberLabel = fc.labels["member"]
		fc.mu.Unlock()
		if memberLabel == "1_2" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if memberLabel != "1_2" {
		t.Fatalf("member label = %q, want 1_2", memberLabel)
	}

	ctx, cancel := context.WithCancel(context.Background())
	le.Run(ctx)

	select {
	case <-handler.becameLeader:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("timed out waiting to become leader")
	}

	cancel()

	select {
	case <-handler.resignedLeader:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting to resign leader")
	}

	le.Close()
	le.Close() // exercises unsubscribe error log
}

func TestLeaderElector_BecomesFollowerWhenLeaseHeldByOther(t *testing.T) {
	myID := &models.Identity{IP: "10.0.0.2", Name: "pod-1", ClusterJoinTime: 2}
	otherID := &models.Identity{IP: "10.0.0.1", Name: "pod-0", ClusterJoinTime: 1}
	holder := otherID.String()
	now := metav1.NewMicroTime(time.Now())
	leaseSec := int32(60)

	existingLease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "test-lease", Namespace: "default"},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &holder,
			LeaseDurationSeconds: &leaseSec,
			AcquireTime:          &now,
			RenewTime:            &now,
		},
	}

	fc := &fakeK8sClient{
		cs:     fake.NewSimpleClientset(existingLease),
		id:     myID,
		labels: map[string]string{},
	}
	handler := &fakeLeaderHandler{
		becameLeader:   make(chan struct{}, 1),
		resignedLeader: make(chan struct{}, 1),
		becameFollower: make(chan *models.Identity, 1),
	}
	cfg := &config.Dcp{
		LeaderElection: config.LeaderElection{
			Config: map[string]string{
				config.KubernetesLeaderElectorLeaseLockNameConfig:      "test-lease",
				config.KubernetesLeaderElectorLeaseLockNamespaceConfig: "default",
				config.KubernetesLeaderElectorLeaseDurationConfig:      "500ms",
				config.KubernetesLeaderElectorRenewDeadlineConfig:      "300ms",
				config.KubernetesLeaderElectorRetryPeriodConfig:        "50ms",
			},
		},
	}

	le := NewLeaderElector(fc, cfg, myID, handler, EventBus.New())
	ctx, cancel := context.WithCancel(context.Background())
	le.Run(ctx)

	select {
	case leader := <-handler.becameFollower:
		if !leader.Equal(otherID) {
			cancel()
			t.Fatalf("expected follower of %+v, got %+v", otherID, leader)
		}
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("timed out waiting for OnBecomeFollower")
	}

	deadline := time.Now().Add(time.Second)
	var role string
	for time.Now().Before(deadline) {
		fc.mu.Lock()
		role = fc.labels["role"]
		fc.mu.Unlock()
		if role == "follower" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if role != "follower" {
		cancel()
		t.Fatalf("role label = %q, want follower", role)
	}

	cancel()
	le.Close()
}

func TestKubernetes_LabelPatchEscapingAndEmptyLeaseRelease(t *testing.T) {
	// Verify JSON Merge Patch safely encodes quotes/braces without injection.
	patchBytes, err := buildLabelPatch(`role`, `leader","injected":"evil`)
	if err != nil {
		t.Fatalf("buildLabelPatch failed: %v", err)
	}
	if string(patchBytes) != `{"metadata":{"labels":{"role":"leader\",\"injected\":\"evil"}}}` {
		t.Fatalf("unexpected patch JSON: %s", string(patchBytes))
	}

	// Empty Lease holderIdentity (ReleaseOnCancel) must NOT panic followers.
	emptyHolder := ""
	now := metav1.NewMicroTime(time.Now())
	leaseSec := int32(60)
	releasedLease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "rel-lease", Namespace: "default"},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &emptyHolder,
			LeaseDurationSeconds: &leaseSec,
			AcquireTime:          &now,
			RenewTime:            &now,
		},
	}

	myID := &models.Identity{IP: "10.0.0.5", Name: "pod-5", ClusterJoinTime: 5}
	fc := &fakeK8sClient{cs: fake.NewSimpleClientset(releasedLease), id: myID, labels: map[string]string{}}
	handler := &fakeLeaderHandler{
		becameLeader:   make(chan struct{}, 1),
		resignedLeader: make(chan struct{}, 1),
		becameFollower: make(chan *models.Identity, 1),
	}
	cfg := &config.Dcp{
		LeaderElection: config.LeaderElection{
			Config: map[string]string{
				config.KubernetesLeaderElectorLeaseLockNameConfig:      "rel-lease",
				config.KubernetesLeaderElectorLeaseLockNamespaceConfig: "default",
				config.KubernetesLeaderElectorLeaseDurationConfig:      "300ms",
				config.KubernetesLeaderElectorRenewDeadlineConfig:      "200ms",
				config.KubernetesLeaderElectorRetryPeriodConfig:        "50ms",
			},
		},
	}
	le := NewLeaderElector(fc, cfg, myID, handler, EventBus.New())
	le.Run(context.Background())

	select {
	case <-handler.becameLeader:
	case <-time.After(3 * time.Second):
		le.Close()
		t.Fatal("timed out acquiring released lease")
	}

	// Close must cancel Run and release leadership cleanly without external ctx cancel.
	le.Close()
	select {
	case <-handler.resignedLeader:
	case <-time.After(time.Second):
		t.Fatal("leader elector Close did not resign leadership")
	}

	// HaMembership.GetInfo unblocks on Close.
	ham := NewHaMembership(&config.Dcp{}, EventBus.New())
	ch := make(chan *membership.Model, 1)
	go func() { ch <- ham.GetInfo() }()
	time.Sleep(15 * time.Millisecond)
	ham.Close()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("HaMembership.GetInfo deadlocked on Close")
	}
}

func TestLeaderElector_DelayedOnNewLeaderCannotDemoteLeader(t *testing.T) {
	myID := &models.Identity{IP: "10.0.0.1", Name: "pod-0", ClusterJoinTime: 1}
	otherID := &models.Identity{IP: "10.0.0.2", Name: "pod-1", ClusterJoinTime: 2}

	enteredFollowerLabel := make(chan struct{})
	releaseFollowerLabel := make(chan struct{})
	var blockOnce sync.Once

	fc := &fakeK8sClient{
		cs:     fake.NewSimpleClientset(),
		id:     myID,
		labels: map[string]string{},
		onAddLabel: func(key, value string) {
			if key == "role" && value == "follower" {
				blockOnce.Do(func() {
					close(enteredFollowerLabel)
					<-releaseFollowerLabel
				})
			}
		},
	}
	handler := &fakeLeaderHandler{
		becameLeader:   make(chan struct{}, 2),
		resignedLeader: make(chan struct{}, 2),
		becameFollower: make(chan *models.Identity, 2),
	}
	bus := EventBus.New()
	cfg := &config.Dcp{
		LeaderElection: config.LeaderElection{
			Config: map[string]string{
				config.KubernetesLeaderElectorLeaseLockNameConfig:      "test-lease",
				config.KubernetesLeaderElectorLeaseLockNamespaceConfig: "default",
			},
		},
	}
	le := NewLeaderElector(fc, cfg, myID, handler, bus).(*leaderElector)
	defer le.Close()

	runCtx, runCancel := context.WithCancel(context.Background())
	defer runCancel()
	callbacks := le.buildCallbacks(runCtx)

	// Start OnNewLeader in a goroutine: OnBecomeFollower must fire IMMEDIATELY
	// before AddLabel("role", "follower") finishes (never blocked on K8s API PATCH).
	newLeaderDone := make(chan struct{})
	go func() {
		defer close(newLeaderDone)
		callbacks.OnNewLeader(otherID.String())
	}()
	<-enteredFollowerLabel
	select {
	case <-handler.becameFollower:
	case <-time.After(time.Second):
		t.Fatal("expected OnBecomeFollower to run immediately before blocking AddLabel finishes")
	}

	// While OnNewLeader is blocked on the network PATCH, this pod wins leadership!
	leaseCtx, leaseCancel := context.WithCancel(runCtx)
	defer leaseCancel()
	callbacks.OnStartedLeading(leaseCtx)

	select {
	case <-handler.becameLeader:
	case <-time.After(time.Second):
		t.Fatal("expected OnBecomeLeader to be invoked")
	}

	// Unblock the delayed OnNewLeader goroutine; it must NOT demote the leader again
	// and must restore the "leader" role label.
	close(releaseFollowerLabel)
	<-newLeaderDone

	if handler.followerCount.Load() != 1 {
		t.Fatalf("delayed OnNewLeader demoted leader after promotion: followerCount=%d, want 1", handler.followerCount.Load())
	}
	fc.mu.Lock()
	role := fc.labels["role"]
	fc.mu.Unlock()
	if role != "leader" {
		t.Fatalf("expected role label to be restored to leader, got %q", role)
	}

	// Stale OnStartedLeading with an already-canceled leaseCtx must not promote.
	canceledLease, cancelLease := context.WithCancel(runCtx)
	cancelLease()
	callbacks.OnStartedLeading(canceledLease)
	select {
	case <-handler.becameLeader:
		t.Fatal("stale OnStartedLeading with canceled leaseCtx must not invoke OnBecomeLeader")
	case <-time.After(30 * time.Millisecond):
	}
}

func TestLeaderElector_MembershipLabelConflatesWithoutBlockingPublish(t *testing.T) {
	myID := &models.Identity{IP: "10.0.0.1", Name: "pod-0", ClusterJoinTime: 1}
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var firstOnce sync.Once
	var patchCount atomic.Int32

	fc := &fakeK8sClient{
		cs:     fake.NewSimpleClientset(),
		id:     myID,
		labels: map[string]string{},
		onAddLabel: func(key, value string) {
			if key == "member" {
				patchCount.Add(1)
				firstOnce.Do(func() {
					close(firstEntered)
					<-releaseFirst
				})
			}
		},
	}
	bus := EventBus.New()
	cfg := &config.Dcp{
		LeaderElection: config.LeaderElection{
			Config: map[string]string{
				config.KubernetesLeaderElectorLeaseLockNameConfig:      "test-lease",
				config.KubernetesLeaderElectorLeaseLockNamespaceConfig: "default",
			},
		},
	}
	le := NewLeaderElector(fc, cfg, myID, &fakeLeaderHandler{
		becameLeader:   make(chan struct{}, 1),
		resignedLeader: make(chan struct{}, 1),
		becameFollower: make(chan *models.Identity, 1),
	}, bus)
	defer le.Close()

	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 2})
	<-firstEntered

	// Publish two rapid updates while AddLabel is blocked: Publish must return immediately.
	start := time.Now()
	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 3})
	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 2, TotalMembers: 4})
	bus.WaitAsync()
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("EventBus publish blocked on slow Kubernetes AddLabel for %s", elapsed)
	}

	close(releaseFirst)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		fc.mu.Lock()
		got := fc.labels["member"]
		fc.mu.Unlock()
		if got == "2_4" {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	fc.mu.Lock()
	got := fc.labels["member"]
	fc.mu.Unlock()
	t.Fatalf("expected conflated member label 2_4, got %q (patches=%d)", got, patchCount.Load())
}

func TestLeaderElector_ConcurrentOnNewLeaderCannotAbortOnStartedLeading(t *testing.T) {
	myID := &models.Identity{IP: "10.0.0.1", Name: "pod-0", ClusterJoinTime: 1}
	otherID := &models.Identity{IP: "10.0.0.2", Name: "pod-1", ClusterJoinTime: 2}

	for iter := range 30 {
		fc := &fakeK8sClient{
			cs:     fake.NewSimpleClientset(),
			id:     myID,
			labels: map[string]string{},
		}
		var leaderCalls atomic.Int32
		handler := &fakeLeaderHandler{
			becameLeader:   make(chan struct{}, 2),
			resignedLeader: make(chan struct{}, 2),
			becameFollower: make(chan *models.Identity, 2),
		}
		cfg := &config.Dcp{
			LeaderElection: config.LeaderElection{
				Config: map[string]string{
					config.KubernetesLeaderElectorLeaseLockNameConfig:      "test-lease",
					config.KubernetesLeaderElectorLeaseLockNamespaceConfig: "default",
				},
			},
		}
		le := NewLeaderElector(fc, cfg, myID, handler, EventBus.New()).(*leaderElector)

		runCtx, runCancel := context.WithCancel(context.Background())
		leaseCtx, leaseCancel := context.WithCancel(runCtx)
		callbacks := le.buildCallbacks(runCtx)

		// Race OnStartedLeading against multiple concurrent stale OnNewLeader callbacks.
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			<-start
			callbacks.OnStartedLeading(leaseCtx)
			leaderCalls.Add(1)
		}()
		for range 2 {
			go func() {
				defer wg.Done()
				<-start
				callbacks.OnNewLeader(otherID.String())
			}()
		}
		close(start)
		wg.Wait()

		select {
		case <-handler.becameLeader:
		default:
			leaseCancel()
			runCancel()
			le.Close()
			t.Fatalf("iter %d: concurrent OnNewLeader aborted OnStartedLeading (zero-leader deadlock)", iter)
		}

		le.roleMu.Lock()
		leading := le.leading
		le.roleMu.Unlock()
		if !leading {
			leaseCancel()
			runCancel()
			le.Close()
			t.Fatalf("iter %d: expected le.leading == true after OnStartedLeading", iter)
		}

		leaseCancel()
		runCancel()
		le.Close()
	}
}

func TestKubernetes_EdgeBranches(t *testing.T) {
	// POD_NAME env overrides os.Hostname().
	t.Setenv("POD_NAME", "env-pod-9")
	if got, err := getPodName(); err != nil || got != "env-pod-9" {
		t.Fatalf("getPodName() = (%q, %v), want (env-pod-9, nil)", got, err)
	}

	// NewClient panics outside an in-cluster Kubernetes environment.
	func() {
		t.Setenv("KUBERNETES_SERVICE_HOST", "")
		t.Setenv("KUBERNETES_SERVICE_PORT", "")
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected NewClient to panic when not in cluster")
			}
		}()
		NewClient()
	}()

	// leaderElector edge branches: empty/invalid OnNewLeader, nil/invalid membership model,
	// nil memberLabelCh fallback, and Run() after Close().
	myID := &models.Identity{IP: "10.0.0.1", Name: "pod-0", ClusterJoinTime: 1}
	fc := &fakeK8sClient{cs: fake.NewSimpleClientset(), id: myID, labels: map[string]string{}}
	handler := &fakeLeaderHandler{
		becameLeader:   make(chan struct{}, 1),
		resignedLeader: make(chan struct{}, 1),
		becameFollower: make(chan *models.Identity, 1),
	}
	cfg := &config.Dcp{
		LeaderElection: config.LeaderElection{
			Config: map[string]string{
				config.KubernetesLeaderElectorLeaseLockNameConfig:      "test-lease",
				config.KubernetesLeaderElectorLeaseLockNamespaceConfig: "default",
			},
		},
	}
	le := NewLeaderElector(fc, cfg, myID, handler, EventBus.New()).(*leaderElector)
	callbacks := le.buildCallbacks(context.Background())
	callbacks.OnNewLeader("")
	callbacks.OnNewLeader("{not-valid-identity")
	if handler.followerCount.Load() != 0 {
		t.Fatalf("expected 0 follower transitions for empty/invalid leader identity, got %d", handler.followerCount.Load())
	}

	le.membershipChangedListener(nil)
	le.membershipChangedListener(&membership.Model{MemberNumber: 0, TotalMembers: 2})

	directLE := &leaderElector{client: fc}
	directLE.membershipChangedListener(&membership.Model{MemberNumber: 2, TotalMembers: 5})
	fc.mu.Lock()
	lbl := fc.labels["member"]
	fc.mu.Unlock()
	if lbl != "2_5" {
		t.Fatalf("direct member label = %q, want 2_5", lbl)
	}

	le.Close()
	le.Run(context.Background()) // must return immediately when already closed
}

type contextFakeK8sClient struct {
	*fakeK8sClient
	onAddCtx func(ctx context.Context, key, value string)
}

func (f *contextFakeK8sClient) AddLabelWithContext(ctx context.Context, key, value string) {
	if f.onAddCtx != nil {
		f.onAddCtx(ctx, key, value)
	}
}

func (f *contextFakeK8sClient) RemoveLabelWithContext(ctx context.Context, key string) {
	if f.onAddCtx != nil {
		f.onAddCtx(ctx, key, "")
	}
}

func TestLeaderElector_CloseCancelsInFlightLabelPatch(t *testing.T) {
	myID := &models.Identity{IP: "10.0.0.1", Name: "pod-0", ClusterJoinTime: 1}
	entered := make(chan struct{})
	canceled := make(chan struct{})
	var once sync.Once

	fc := &contextFakeK8sClient{
		fakeK8sClient: &fakeK8sClient{cs: fake.NewSimpleClientset(), id: myID, labels: map[string]string{}},
		onAddCtx: func(ctx context.Context, key, _ string) {
			if key == "member" {
				once.Do(func() { close(entered) })
				<-ctx.Done()
				close(canceled)
			}
		},
	}
	bus := EventBus.New()
	cfg := &config.Dcp{
		LeaderElection: config.LeaderElection{
			Config: map[string]string{
				config.KubernetesLeaderElectorLeaseLockNameConfig:      "test-lease",
				config.KubernetesLeaderElectorLeaseLockNamespaceConfig: "default",
			},
		},
	}
	le := NewLeaderElector(fc, cfg, myID, &fakeLeaderHandler{
		becameLeader:   make(chan struct{}, 1),
		resignedLeader: make(chan struct{}, 1),
		becameFollower: make(chan *models.Identity, 1),
	}, bus)

	bus.Publish(helpers.MembershipChangedBusEventName, &membership.Model{MemberNumber: 1, TotalMembers: 2})
	<-entered

	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		le.Close()
	}()

	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("expected Close() to cancel in-flight member label PATCH context")
	}
	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("Close() hung waiting for member label worker")
	}
}
