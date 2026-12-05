package servicediscovery

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/Trendyol/go-dcp/models"
	"github.com/asaskevich/EventBus"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
)

type testPKI struct {
	caPath         string
	otherCAPath    string
	serverCertPath string
	serverKeyPath  string
	clientCertPath string
	clientKeyPath  string
}

func writePEM(t *testing.T, path, blockType string, der []byte) {
	t.Helper()
	b := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatalf("write PEM %s: %v", path, err)
	}
}

func generateTestCA(t *testing.T, cn string) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key, der
}

func generateLeafCert(
	t *testing.T,
	caCert *x509.Certificate,
	caKey *ecdsa.PrivateKey,
	serial int64,
	cn string,
	dnsNames []string,
	ips []net.IP,
	extUsage x509.ExtKeyUsage,
) ([]byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{extUsage},
		DNSNames:     dnsNames,
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return der, keyDER
}

func generateTestPKI(t *testing.T) testPKI {
	t.Helper()
	dir := t.TempDir()

	caCert, caKey, caDER := generateTestCA(t, "test-dcp-ca")
	_, _, otherCADER := generateTestCA(t, "untrusted-ca")

	srvDER, srvKeyDER := generateLeafCert(
		t, caCert, caKey, 2, "leader.test.local",
		[]string{"leader.test.local"}, []net.IP{net.ParseIP("127.0.0.1")}, x509.ExtKeyUsageServerAuth,
	)
	cliDER, cliKeyDER := generateLeafCert(
		t, caCert, caKey, 3, "follower.test.local",
		[]string{"follower.test.local"}, []net.IP{net.ParseIP("127.0.0.1")}, x509.ExtKeyUsageClientAuth,
	)

	pki := testPKI{
		caPath:         filepath.Join(dir, "ca.crt"),
		otherCAPath:    filepath.Join(dir, "other-ca.crt"),
		serverCertPath: filepath.Join(dir, "server.crt"),
		serverKeyPath:  filepath.Join(dir, "server.key"),
		clientCertPath: filepath.Join(dir, "client.crt"),
		clientKeyPath:  filepath.Join(dir, "client.key"),
	}
	writePEM(t, pki.caPath, "CERTIFICATE", caDER)
	writePEM(t, pki.otherCAPath, "CERTIFICATE", otherCADER)
	writePEM(t, pki.serverCertPath, "CERTIFICATE", srvDER)
	writePEM(t, pki.serverKeyPath, "EC PRIVATE KEY", srvKeyDER)
	writePEM(t, pki.clientCertPath, "CERTIFICATE", cliDER)
	writePEM(t, pki.clientKeyPath, "EC PRIVATE KEY", cliKeyDER)
	return pki
}

func TestGRPCCodec_RoundTripAndErrors(t *testing.T) {
	c := sessionCodec{}
	if c.Name() != "proto" {
		t.Fatalf("codec name = %q, want proto", c.Name())
	}

	orig := &sessionMessage{
		RequestID:          42,
		Kind:               messageKindRebalanceRequest,
		From:               &models.Identity{IP: "10.0.0.1", Name: "leader", ClusterJoinTime: 1234567},
		Identity:           &models.Identity{IP: "10.0.0.2", Name: "follower", ClusterJoinTime: 7654321},
		MemberNumber:       2,
		TotalMembers:       5,
		OK:                 true,
		Error:              "sample-error",
		MemberIDs:          []string{"pod-a", "pod-b", "pod-c"},
		Epoch:              9876543210,
		AssignmentStrategy: config.VBucketAssignmentConsistent,
	}
	bs, err := c.Marshal(orig)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}

	// Append an unknown field (tag 99) to verify forward-compatible skipping.
	raw := bs.Materialize()
	raw = protowire.AppendTag(raw, 99, protowire.VarintType)
	raw = protowire.AppendVarint(raw, 999)

	var decoded sessionMessage
	if err := c.Unmarshal(mem.BufferSlice{mem.SliceBuffer(raw)}, &decoded); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	if decoded.RequestID != orig.RequestID || decoded.Kind != orig.Kind ||
		!decoded.From.Equal(orig.From) || decoded.From.ClusterJoinTime != orig.From.ClusterJoinTime ||
		!decoded.Identity.Equal(orig.Identity) || decoded.Identity.ClusterJoinTime != orig.Identity.ClusterJoinTime ||
		decoded.MemberNumber != orig.MemberNumber || decoded.TotalMembers != orig.TotalMembers ||
		decoded.OK != orig.OK || decoded.Error != orig.Error ||
		!slices.Equal(decoded.MemberIDs, orig.MemberIDs) ||
		decoded.Epoch != orig.Epoch || decoded.AssignmentStrategy != orig.AssignmentStrategy {
		t.Fatalf("decoded mismatch: got %+v, want %+v", decoded, *orig)
	}
	if messageKindReleasedReport.isResponse() || messageKindBarrierReady.isResponse() {
		t.Fatal("notification message kinds must not be marked as responses")
	}

	if _, err := c.Marshal("wrong-type"); err == nil {
		t.Fatal("expected error marshaling wrong type")
	}
	if err := c.Unmarshal(bs, "wrong-type"); err == nil {
		t.Fatal("expected error unmarshaling into wrong type")
	}
	if err := unmarshalSessionMessage([]byte{0xff, 0xff}, &decoded); err == nil {
		t.Fatal("expected error on truncated protobuf varint")
	}
}

func TestBuildTLSConfig_Validation(t *testing.T) {
	if cfg, err := BuildServerTLSConfig(config.RPCTLS{}); err != nil || cfg != nil {
		t.Fatalf("expected nil server TLS config when disabled, got cfg=%v err=%v", cfg, err)
	}
	if cfg, err := BuildClientTLSConfig(config.RPCTLS{}); err != nil || cfg != nil {
		t.Fatalf("expected nil client TLS config when disabled, got cfg=%v err=%v", cfg, err)
	}

	if _, err := BuildServerTLSConfig(config.RPCTLS{Enabled: true}); err == nil {
		t.Fatal("expected error for missing server cert/key")
	}
	if _, err := BuildClientTLSConfig(config.RPCTLS{Enabled: true, CertPath: "/tmp/only-cert.pem"}); err == nil {
		t.Fatal("expected error for partial client cert/key")
	}

	badCAPath := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(badCAPath, []byte("not-a-cert"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := BuildClientTLSConfig(config.RPCTLS{Enabled: true, CAPath: badCAPath}); err == nil {
		t.Fatal("expected error for invalid CA PEM")
	}
}

func TestGRPCBidiStream_TLSAndMTLS(t *testing.T) {
	pki := generateTestPKI(t)
	leaderID := &models.Identity{IP: "127.0.0.1", Name: "leader", ClusterJoinTime: 1}
	followerID := &models.Identity{IP: "127.0.0.1", Name: "follower", ClusterJoinTime: 2}

	t.Run("server TLS with custom CA and ServerName override", func(t *testing.T) {
		port := getFreePort(t)
		leaderSD := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
		leaderSD.BeLeader()
		followerBus := EventBus.New()
		followerSD := NewServiceDiscovery(&config.Dcp{}, followerBus)
		gotModel := make(chan *membership.Model, 1)
		if err := followerBus.Subscribe(helpers.MembershipChangedBusEventName, func(m *membership.Model) {
			gotModel <- m
		}); err != nil {
			t.Fatal(err)
		}

		srv := NewServer(port, leaderID, leaderSD, WithServerTLS(config.RPCTLS{
			Enabled:  true,
			CertPath: pki.serverCertPath,
			KeyPath:  pki.serverKeyPath,
		}))
		srv.Listen()
		defer srv.Shutdown()

		// Plaintext client must fail against TLS server.
		plainCli := &client{
			port:           port,
			myIdentity:     followerID,
			targetIdentity: leaderID,
			dialTimeout:    300 * time.Millisecond,
			dialRetryDelay: time.Millisecond,
		}
		if err := plainCli.connect(); err == nil {
			_ = plainCli.Close()
			t.Fatal("expected plaintext client to fail against TLS server")
		}

		// Client with wrong CA must fail certificate verification.
		badCACli := &client{
			port:           port,
			myIdentity:     followerID,
			targetIdentity: leaderID,
			tlsOpts:        config.RPCTLS{Enabled: true, CAPath: pki.otherCAPath, ServerName: "leader.test.local"},
			dialTimeout:    300 * time.Millisecond,
			dialRetryDelay: time.Millisecond,
		}
		if err := badCACli.connect(); err == nil {
			_ = badCACli.Close()
			t.Fatal("expected untrusted CA client to fail TLS handshake")
		}

		// Valid TLS client dialing by IP with ServerName SNI succeeds full bidi flow.
		c, err := NewClient(
			port,
			followerID,
			leaderID,
			WithClientTLS(config.RPCTLS{
				Enabled:    true,
				CAPath:     pki.caPath,
				ServerName: "leader.test.local",
			}),
			WithClientServiceDiscovery(followerSD),
		)
		if err != nil {
			t.Fatalf("TLS NewClient failed: %v", err)
		}
		defer func() { _ = c.Close() }()

		if err := c.Ping(); err != nil {
			t.Fatalf("TLS Ping failed: %v", err)
		}
		if err := c.Register(); err != nil {
			t.Fatalf("TLS Register failed: %v", err)
		}

		// Concurrent bi-directional Ping & Rebalance across both ends of the TLS stream.
		svc, ok := leaderSD.services.Load("follower")
		if !ok || svc == nil {
			t.Fatal("follower not registered on TLS leader")
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for range 10 {
				if pErr := c.Ping(); pErr != nil {
					t.Errorf("follower->leader TLS Ping error: %v", pErr)
				}
			}
		}()
		go func() {
			defer wg.Done()
			for range 10 {
				if pErr := svc.Client.Ping(); pErr != nil {
					t.Errorf("leader->follower TLS Ping error: %v", pErr)
				}
			}
		}()
		wg.Wait()

		if err := svc.Client.Rebalance(2, 3); err != nil {
			t.Fatalf("leader->follower TLS Rebalance failed: %v", err)
		}
		select {
		case m := <-gotModel:
			if m.MemberNumber != 2 || m.TotalMembers != 3 {
				t.Fatalf("unexpected model: %+v", m)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for TLS bidi Rebalance on follower")
		}

		// Closing follower client removes follower from leader automatically on stream EOF.
		if err := c.Close(); err != nil {
			t.Fatalf("client Close failed: %v", err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if len(leaderSD.GetAll()) == 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if got := leaderSD.GetAll(); len(got) != 0 {
			t.Fatalf("expected follower evicted on bidi stream close, still have %v", got)
		}
	})

	t.Run("mutual TLS requires valid client certificate and RemoveAll closes follower stream", func(t *testing.T) {
		port := getFreePort(t)
		leaderSD := NewServiceDiscovery(&config.Dcp{}, EventBus.New()).(*serviceDiscovery)
		leaderSD.BeLeader()
		followerBus := EventBus.New()
		followerSD := NewServiceDiscovery(&config.Dcp{}, followerBus)

		srv := NewServer(port, leaderID, leaderSD, WithServerTLS(config.RPCTLS{
			Enabled:    true,
			CertPath:   pki.serverCertPath,
			KeyPath:    pki.serverKeyPath,
			CAPath:     pki.caPath,
			ClientAuth: true,
		}))
		srv.Listen()
		defer srv.Shutdown()

		// Client without client certificate must fail mTLS.
		noCertCli := &client{
			port:           port,
			myIdentity:     followerID,
			targetIdentity: leaderID,
			tlsOpts:        config.RPCTLS{Enabled: true, CAPath: pki.caPath},
			dialTimeout:    300 * time.Millisecond,
			callTimeout:    300 * time.Millisecond,
			dialRetryDelay: time.Millisecond,
			callRetryDelay: time.Millisecond,
		}
		if err := noCertCli.connect(); err == nil {
			// TLS 1.3 delivers client-cert rejection on first stream frame if handshake deferred it.
			pingErr := noCertCli.Ping()
			_ = noCertCli.Close()
			if pingErr == nil {
				t.Fatal("expected mTLS server to reject client without certificate")
			}
		}

		// Client with valid client certificate succeeds mTLS.
		c, err := NewClient(
			port,
			followerID,
			leaderID,
			WithClientTLS(config.RPCTLS{
				Enabled:  true,
				CertPath: pki.clientCertPath,
				KeyPath:  pki.clientKeyPath,
				CAPath:   pki.caPath,
			}),
			WithClientServiceDiscovery(followerSD),
		)
		if err != nil {
			t.Fatalf("mTLS NewClient failed: %v", err)
		}
		defer func() { _ = c.Close() }()

		if err := c.Register(); err != nil {
			t.Fatalf("mTLS Register failed: %v", err)
		}
		if got := leaderSD.GetAll(); len(got) != 1 || got[0] != "follower" {
			t.Fatalf("expected follower registered over mTLS, got %v", got)
		}

		// Server-side RemoveAll notifies and closes the follower's bi-directional stream cleanly.
		leaderSD.RemoveAll()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if !c.IsConnected() {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if c.IsConnected() {
			t.Fatal("expected follower client to observe stream close after leader RemoveAll")
		}
	})
}

func TestTLS_DynamicCertAndCARotation(t *testing.T) {
	pki1 := generateTestPKI(t)
	pki2 := generateTestPKI(t)

	srvCfg, err := BuildServerTLSConfig(config.RPCTLS{
		Enabled:    true,
		CertPath:   pki1.serverCertPath,
		KeyPath:    pki1.serverKeyPath,
		CAPath:     pki1.caPath,
		ClientAuth: true,
	})
	if err != nil {
		t.Fatalf("BuildServerTLSConfig failed: %v", err)
	}
	cliCfg, err := BuildClientTLSConfig(config.RPCTLS{
		Enabled:  true,
		CertPath: pki1.clientCertPath,
		KeyPath:  pki1.clientKeyPath,
		CAPath:   pki1.caPath,
	})
	if err != nil {
		t.Fatalf("BuildClientTLSConfig failed: %v", err)
	}

	certBefore, err := srvCfg.GetCertificate(nil)
	if err != nil || certBefore == nil {
		t.Fatalf("GetCertificate before rotation failed: %v", err)
	}
	cliBefore, err := cliCfg.GetClientCertificate(nil)
	if err != nil || cliBefore == nil {
		t.Fatalf("GetClientCertificate before rotation failed: %v", err)
	}
	dynBefore, err := srvCfg.GetConfigForClient(nil)
	if err != nil || dynBefore == nil || dynBefore.ClientCAs == nil {
		t.Fatalf("GetConfigForClient before rotation failed: %v", err)
	}

	// Overwrite server, client, and CA PEM files with pki2 and bump mtime explicitly.
	future := time.Now().Add(5 * time.Second)
	overwrite := func(dst, src string) {
		t.Helper()
		data, rErr := os.ReadFile(src)
		if rErr != nil {
			t.Fatal(rErr)
		}
		if wErr := os.WriteFile(dst, data, 0o600); wErr != nil {
			t.Fatal(wErr)
		}
		if cErr := os.Chtimes(dst, future, future); cErr != nil {
			t.Fatal(cErr)
		}
	}
	overwrite(pki1.serverCertPath, pki2.serverCertPath)
	overwrite(pki1.serverKeyPath, pki2.serverKeyPath)
	overwrite(pki1.clientCertPath, pki2.clientCertPath)
	overwrite(pki1.clientKeyPath, pki2.clientKeyPath)
	overwrite(pki1.caPath, pki2.caPath)

	certAfter, err := srvCfg.GetCertificate(nil)
	if err != nil || slices.Equal(certBefore.Certificate[0], certAfter.Certificate[0]) {
		t.Fatalf("expected server GetCertificate to reload rotated cert (err=%v)", err)
	}
	cliAfter, err := cliCfg.GetClientCertificate(nil)
	if err != nil || slices.Equal(cliBefore.Certificate[0], cliAfter.Certificate[0]) {
		t.Fatalf("expected client GetClientCertificate to reload rotated cert (err=%v)", err)
	}
	dynAfter, err := srvCfg.GetConfigForClient(nil)
	if err != nil || dynAfter.ClientCAs.Equal(dynBefore.ClientCAs) {
		t.Fatalf("expected server GetConfigForClient to reload rotated ClientCAs (err=%v)", err)
	}
	if !slices.Contains(dynAfter.NextProtos, "h2") {
		t.Fatalf("expected NextProtos to contain h2, got %v", dynAfter.NextProtos)
	}

	// Corrupt partial write retains last known good cert instead of failing handshakes.
	future2 := future.Add(5 * time.Second)
	if err := os.WriteFile(pki1.serverCertPath, []byte("not-a-cert"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(pki1.serverCertPath, future2, future2)
	certFallback, err := srvCfg.GetCertificate(nil)
	if err != nil || !slices.Equal(certAfter.Certificate[0], certFallback.Certificate[0]) {
		t.Fatalf("expected cached server cert on corrupt reload (err=%v)", err)
	}
}
