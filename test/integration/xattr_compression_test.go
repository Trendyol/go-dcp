package integration

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

func mustCreateDocWithXattr(t *testing.T, agent *gocbcore.Agent, key, path string, val []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	opm := couchbase.NewAsyncOp(ctx)
	errCh := make(chan error, 1)
	op, err := agent.MutateIn(gocbcore.MutateInOptions{
		Key: []byte(key),
		Ops: []gocbcore.SubDocOp{
			{
				Op:    memd.SubDocOpDictSet,
				Flags: memd.SubdocFlagXattrPath,
				Path:  path,
				Value: val,
			},
		},
		Flags:         memd.SubdocDocFlagMkDoc,
		Deadline:      time.Now().Add(15 * time.Second),
		RetryStrategy: gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(res *gocbcore.MutateInResult, cbErr error) {
		switch {
		case cbErr != nil:
			errCh <- cbErr
		case res != nil && len(res.Ops) > 0 && res.Ops[0].Err != nil:
			errCh <- res.Ops[0].Err
		default:
			errCh <- nil
		}
		opm.Resolve()
	})
	if err := opm.Wait(op, err); err != nil {
		t.Fatalf("mutate xattr-only doc %s failed: %v", key, err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("mutate xattr-only doc %s callback failed: %v", key, err)
	}
}

func mustUpsertXattr(t *testing.T, agent *gocbcore.Agent, key, path string, val []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := couchbase.UpsertXattrs(ctx, agent, "_default", "_default", []byte(key), path, val, 0); err != nil {
		t.Fatalf("UpsertXattrs(%s, %s) failed: %v", key, path, err)
	}
}

func TestIntegration_XattrsAndCompressionModes_NoDataLoss(t *testing.T) {
	env := getClusterEnv(t)

	// Use active compression on Couchbase >= 5.5 so Couchbase Snappy-compresses compressible
	// documents & XATTR sections on the server, exercising both compressed and uncompressed wire paths.
	const bucket = "dcp-it-xattr-comp"
	compressionMode := ""
	if env.versionAtLeast(t, 5, 5) {
		compressionMode = "active"
	}
	env.createBucketWithCompression(t, bucket, "couchbase", 100, 0, compressionMode)
	writer := env.connectKVClient(t, bucket)
	agent := writer.GetAgent()

	smallBody := []byte(`{"kind":"small","value":123}`)
	largeBody := []byte(fmt.Sprintf(`{"kind":"large","pad":"%s"}`, strings.Repeat("couchbase-xattr-compression-", 300)))
	largePlainBody := []byte(fmt.Sprintf(`{"kind":"plain-large","pad":"%s"}`, strings.Repeat("plain-compressible-json-body-", 300)))

	smallMeta := []byte(`{"source":"integration","version":1}`)
	smallAudit := []byte(`{"actor":"go-dcp-test"}`)
	sysApp := []byte(`{"internal":true,"tag":"sys-xattr"}`)
	largeMeta := []byte(fmt.Sprintf(`{"blob":"%s"}`, strings.Repeat("compressible-xattr-metadata-", 80)))

	// 1. Small doc with user + system xattrs.
	writeDocsWithOptions(t, writer, "_default", "_default", "xsmall", 0, 1, string(smallBody), 0)
	mustUpsertXattr(t, agent, "xsmall-0", "meta", smallMeta)
	mustUpsertXattr(t, agent, "xsmall-0", "audit", smallAudit)
	mustUpsertXattr(t, agent, "xsmall-0", "_app", sysApp)

	// 2. Large compressible doc with large user + system xattrs (Snappy-compressed by active bucket).
	writeDocsWithOptions(t, writer, "_default", "_default", "xlarge", 0, 1, string(largeBody), 0)
	mustUpsertXattr(t, agent, "xlarge-0", "meta", largeMeta)
	mustUpsertXattr(t, agent, "xlarge-0", "_app", sysApp)

	// 3. Large compressible doc WITHOUT xattrs (Snappy-compressed plain JSON body).
	writeDocsWithOptions(t, writer, "_default", "_default", "xplain", 0, 1, string(largePlainBody), 0)

	// 4. MkDoc xattr document (Couchbase initializes body to "{}") + truly 0-byte empty body + large binary body.
	// Couchbase Subdoc requires separate MutateIn calls when modifying distinct XATTR roots (user vs system).
	mustCreateDocWithXattr(t, agent, "xonly-0", "meta", smallMeta)
	mustUpsertXattr(t, agent, "xonly-0", "_app", sysApp)

	ctxEmpty, cancelEmpty := context.WithTimeout(context.Background(), 15*time.Second)
	if err := couchbase.CreateDocument(ctxEmpty, agent, "_default", "_default", []byte("xempty-0"), []byte{}, 0, 0); err != nil {
		cancelEmpty()
		t.Fatalf("create xempty-0: %v", err)
	}
	cancelEmpty()
	mustUpsertXattr(t, agent, "xempty-0", "meta", smallMeta)
	mustUpsertXattr(t, agent, "xempty-0", "_app", sysApp)

	largeBinBody := bytes.Repeat([]byte{0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x42}, 800)
	ctxBin, cancelBin := context.WithTimeout(context.Background(), 15*time.Second)
	if err := couchbase.CreateDocument(ctxBin, agent, "_default", "_default", []byte("xbin-0"), largeBinBody, 0, 0); err != nil {
		cancelBin()
		t.Fatalf("create xbin-0: %v", err)
	}
	cancelBin()
	mustUpsertXattr(t, agent, "xbin-0", "meta", largeMeta)
	mustUpsertXattr(t, agent, "xbin-0", "_app", sysApp)

	modes := []struct {
		name               string
		includeXattrs      bool
		disableCompression bool
	}{
		{name: "xattr_on_compression_on", includeXattrs: true, disableCompression: false},
		{name: "xattr_on_compression_off", includeXattrs: true, disableCompression: true},
		{name: "xattr_off_compression_on", includeXattrs: false, disableCompression: false},
		{name: "xattr_off_compression_off", includeXattrs: false, disableCompression: true},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			cfg := env.baseConfig(bucket, "it-"+tc.name)
			cfg.Metadata = config.Metadata{Type: config.MetadataTypeNoop}
			cfg.Dcp.Config.IncludeXattrs = tc.includeXattrs
			cfg.Dcp.Config.DisableCompression = tc.disableCompression

			var mu sync.Mutex
			muts := make(map[string]models.DcpMutation)
			dels := make(map[string]models.DcpDeletion)

			listener := func(ctx *models.ListenerContext) {
				switch ev := ctx.Event.(type) {
				case models.DcpMutation:
					mu.Lock()
					muts[string(ev.Key)] = ev
					mu.Unlock()
				case models.DcpDeletion:
					mu.Lock()
					dels[string(ev.Key)] = ev
					mu.Unlock()
				}
				ctx.Ack()
			}

			connector, done := startDcpAsync(t, cfg, listener)
			waitDcpReady(t, connector, 30*time.Second)

			// Write a fresh document with user + system xattrs for deletion tombstone verification.
			delKey := "xdel-" + tc.name
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			if err := couchbase.CreateDocument(ctx, agent, "_default", "_default", []byte(delKey), smallBody, 0, 0); err != nil {
				cancel()
				t.Fatalf("create %s: %v", delKey, err)
			}
			cancel()
			mustUpsertXattr(t, agent, delKey, "meta", smallMeta)
			mustUpsertXattr(t, agent, delKey, "_app", sysApp)

			// Wait for initial mutations before deleting so Couchbase doesn't deduplicate SET+DELETE.
			waitForCondition(t, 45*time.Second, "all fixture mutations received", func() bool {
				mu.Lock()
				defer mu.Unlock()
				if _, ok := muts["xsmall-0"]; !ok {
					return false
				}
				if _, ok := muts["xlarge-0"]; !ok {
					return false
				}
				if _, ok := muts["xplain-0"]; !ok {
					return false
				}
				if _, ok := muts["xbin-0"]; !ok {
					return false
				}
				if _, ok := muts["xempty-0"]; !ok {
					return false
				}
				if _, ok := muts["xonly-0"]; !ok {
					return false
				}
				if _, ok := muts[delKey]; !ok {
					return false
				}
				return true
			})

			// Delete delKey: Couchbase retains system xattr (_app) on the tombstone and strips user xattrs.
			deleteDocs(t, writer, "_default", "_default", []string{delKey})
			waitForCondition(t, 45*time.Second, "tombstone deletion received", func() bool {
				mu.Lock()
				defer mu.Unlock()
				_, ok := dels[delKey]
				return ok
			})

			connector.Close()
			<-done

			assertCleanFlags := func(label string, dt uint8) {
				t.Helper()
				if dt&uint8(memd.DatatypeFlagCompressed) != 0 {
					t.Fatalf("%s: compressed datatype flag still set (%08b)", label, dt)
				}
				if dt&uint8(memd.DatatypeFlagXattrs) != 0 {
					t.Fatalf("%s: xattrs datatype flag still set (%08b)", label, dt)
				}
			}

			// Verify clean bodies in ALL modes (ensuring go-dcp-redis and existing consumers never see xattr framing bytes).
			if ev := muts["xsmall-0"]; !bytes.Equal(ev.Value, smallBody) {
				t.Fatalf("xsmall-0 body = %q, want %q", ev.Value, smallBody)
			} else {
				assertCleanFlags("xsmall-0", ev.Datatype)
			}
			if ev := muts["xlarge-0"]; !bytes.Equal(ev.Value, largeBody) {
				t.Fatalf("xlarge-0 body mismatch: got len=%d want len=%d", len(ev.Value), len(largeBody))
			} else {
				assertCleanFlags("xlarge-0", ev.Datatype)
			}
			if ev := muts["xplain-0"]; !bytes.Equal(ev.Value, largePlainBody) {
				t.Fatalf("xplain-0 body mismatch: got len=%d want len=%d", len(ev.Value), len(largePlainBody))
			} else {
				assertCleanFlags("xplain-0", ev.Datatype)
				if ev.HasXattrs() || ev.Xattrs != nil {
					t.Fatalf("xplain-0 should not have xattrs, got %v", ev.Xattrs)
				}
			}
			if ev := muts["xbin-0"]; !bytes.Equal(ev.Value, largeBinBody) {
				t.Fatalf("xbin-0 binary body mismatch: got len=%d want len=%d", len(ev.Value), len(largeBinBody))
			} else {
				assertCleanFlags("xbin-0", ev.Datatype)
			}
			if ev := muts["xempty-0"]; len(ev.Value) != 0 {
				t.Fatalf("xempty-0 expected 0-byte body, got %q", ev.Value)
			} else {
				assertCleanFlags("xempty-0", ev.Datatype)
			}
			if ev := muts["xonly-0"]; len(ev.Value) != 0 && string(ev.Value) != "{}" {
				t.Fatalf("xonly-0 expected empty or '{}' body, got %q", ev.Value)
			} else {
				assertCleanFlags("xonly-0", ev.Datatype)
			}

			delEv := dels[delKey]
			assertCleanFlags(delKey, delEv.Datatype)
			if len(delEv.Value) != 0 {
				t.Fatalf("%s deletion Value = %q, want empty body", delKey, delEv.Value)
			}

			if tc.includeXattrs {
				sm := muts["xsmall-0"]
				if !sm.HasXattrs() ||
					!bytes.Equal(sm.Xattrs["meta"], smallMeta) ||
					!bytes.Equal(sm.Xattrs["audit"], smallAudit) ||
					!bytes.Equal(sm.Xattrs["_app"], sysApp) {
					t.Fatalf("xsmall-0 xattrs mismatch: got %v", sm.Xattrs)
				}

				lg := muts["xlarge-0"]
				if !lg.HasXattrs() ||
					!bytes.Equal(lg.Xattrs["meta"], largeMeta) ||
					!bytes.Equal(lg.Xattrs["_app"], sysApp) {
					t.Fatalf("xlarge-0 xattrs mismatch: metaLen=%d app=%q", len(lg.Xattrs["meta"]), lg.Xattrs["_app"])
				}

				xb := muts["xbin-0"]
				if !xb.HasXattrs() ||
					!bytes.Equal(xb.Xattrs["meta"], largeMeta) ||
					!bytes.Equal(xb.Xattrs["_app"], sysApp) {
					t.Fatalf("xbin-0 xattrs mismatch: metaLen=%d app=%q", len(xb.Xattrs["meta"]), xb.Xattrs["_app"])
				}

				xe := muts["xempty-0"]
				if !xe.HasXattrs() || !bytes.Equal(xe.Xattrs["meta"], smallMeta) || !bytes.Equal(xe.Xattrs["_app"], sysApp) {
					t.Fatalf("xempty-0 xattrs mismatch: got %v", xe.Xattrs)
				}

				xo := muts["xonly-0"]
				if !xo.HasXattrs() || !bytes.Equal(xo.Xattrs["meta"], smallMeta) || !bytes.Equal(xo.Xattrs["_app"], sysApp) {
					t.Fatalf("xonly-0 xattrs mismatch: got %v", xo.Xattrs)
				}

				// Deleted tombstone must retain system xattr _app while pruning user xattr meta.
				if !delEv.HasXattrs() || !bytes.Equal(delEv.Xattrs["_app"], sysApp) {
					t.Fatalf("%s deletion missing system xattr _app: got %v", delKey, delEv.Xattrs)
				}
				if _, hasUser := delEv.Xattrs["meta"]; hasUser {
					t.Fatalf("%s deletion unexpectedly retained user xattr meta", delKey)
				}
			} else {
				for _, k := range []string{"xsmall-0", "xlarge-0", "xplain-0", "xbin-0", "xempty-0", "xonly-0", delKey} {
					if ev := muts[k]; ev.HasXattrs() || ev.Xattrs != nil {
						t.Fatalf("includeXattrs=false but %s had xattrs: %v", k, ev.Xattrs)
					}
				}
				if delEv.HasXattrs() || delEv.Xattrs != nil {
					t.Fatalf("includeXattrs=false but deletion %s had xattrs: %v", delKey, delEv.Xattrs)
				}
			}
		})
	}
}
