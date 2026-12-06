package models

import (
	"testing"

	"github.com/couchbase/gocbcore/v10"
)

func TestEmptyEventHandler(t *testing.T) {
	h := DefaultEventHandler
	h.BeforeRebalanceStart()
	h.AfterRebalanceStart()
	h.BeforeRebalanceEnd()
	h.AfterRebalanceEnd()
	h.BeforeStreamStart()
	h.AfterStreamStart()
	h.BeforeStreamStop()
	h.AfterStreamStop()

	sh := DefaultSystemEventHandler
	sh.OnCollectionCreated(DcpCollectionCreation{})
	sh.OnCollectionDeleted(DcpCollectionDeletion{})
	sh.OnCollectionFlushed(DcpCollectionFlush{})
	sh.OnCollectionModified(DcpCollectionModification{})
	sh.OnScopeCreated(DcpScopeCreation{})
	sh.OnScopeDeleted(DcpScopeDeletion{})
}

func TestIdentity(t *testing.T) {
	id := &Identity{
		IP:              "10.0.0.1",
		Name:            "pod-0",
		ClusterJoinTime: 123456789,
	}

	serialized := id.String()
	parsed := NewIdentityFromStr(serialized)
	if !id.Equal(parsed) {
		t.Fatalf("expected equal identities, got %+v vs %+v", id, parsed)
	}
	if parsed.ClusterJoinTime != id.ClusterJoinTime {
		t.Fatalf("ClusterJoinTime = %d, want %d", parsed.ClusterJoinTime, id.ClusterJoinTime)
	}

	if id.Equal(&Identity{IP: "10.0.0.2", Name: "pod-0"}) {
		t.Fatal("expected Equal to return false for different IP")
	}
	if id.Equal(&Identity{IP: "10.0.0.1", Name: "pod-1"}) {
		t.Fatal("expected Equal to return false for different Name")
	}
	if id.Equal(nil) || (*Identity)(nil).Equal(id) || !(*Identity)(nil).Equal(nil) {
		t.Fatal("unexpected nil Equal results")
	}
	if _, err := ParseIdentityFromStr(""); err == nil {
		t.Fatal("expected error for empty identity string")
	}
	if _, err := ParseIdentityFromStr("{bad"); err == nil {
		t.Fatal("expected error for malformed identity JSON")
	}
	if _, err := ParseIdentityFromStr("null"); err == nil {
		t.Fatal("expected error for null identity JSON")
	}
	if _, err := ParseIdentityFromStr("{}"); err == nil {
		t.Fatal("expected error for empty object identity JSON")
	}
	if _, err := ParseIdentityFromStr(`{"IP":"10.0.0.1"}`); err == nil {
		t.Fatal("expected error for identity missing Name")
	}
}

func TestNewIdentityFromStr_PanicsOnInvalidJSON(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on invalid identity JSON")
		}
	}()

	NewIdentityFromStr("{not-json")
}

func TestVbIDRange_In(t *testing.T) {
	r := &VbIDRange{Start: 10, End: 20}

	cases := []struct {
		vbID uint16
		want bool
	}{
		{9, false},
		{10, true},
		{15, true},
		{20, true},
		{21, false},
	}

	for _, tc := range cases {
		if got := r.In(tc.vbID); got != tc.want {
			t.Errorf("In(%d) = %v, want %v", tc.vbID, got, tc.want)
		}
	}
}

func TestInternalDcpMutation_IsCreated(t *testing.T) {
	created := &InternalDcpMutation{DcpMutation: &gocbcore.DcpMutation{RevNo: 1}}
	if !created.IsCreated() {
		t.Fatal("expected RevNo=1 to be IsCreated=true")
	}

	updated := &InternalDcpMutation{DcpMutation: &gocbcore.DcpMutation{RevNo: 2}}
	if updated.IsCreated() {
		t.Fatal("expected RevNo=2 to be IsCreated=false")
	}

	if created.HasXattrs() {
		t.Fatal("expected HasXattrs=false when Xattrs is nil")
	}
	withXattr := &InternalDcpMutation{Xattrs: map[string][]byte{"meta": []byte(`{"a":1}`)}}
	if !withXattr.HasXattrs() {
		t.Fatal("expected HasXattrs=true when Xattrs is non-empty")
	}

	delNoXattr := &InternalDcpDeletion{}
	if delNoXattr.HasXattrs() {
		t.Fatal("expected deletion HasXattrs=false when Xattrs is nil")
	}
	delWithXattr := &InternalDcpDeletion{Xattrs: map[string][]byte{"_sync": []byte(`{}`)}}
	if !delWithXattr.HasXattrs() {
		t.Fatal("expected deletion HasXattrs=true when Xattrs is non-empty")
	}
}

func TestNewEmptyCheckpointDocument(t *testing.T) {
	doc := NewEmptyCheckpointDocument("bucket-uuid-1")
	if doc.BucketUUID != "bucket-uuid-1" {
		t.Fatalf("BucketUUID = %q, want bucket-uuid-1", doc.BucketUUID)
	}
	if doc.Checkpoint == nil || doc.Checkpoint.Snapshot == nil {
		t.Fatal("expected Checkpoint and Snapshot to be initialized")
	}
	if doc.Checkpoint.VbUUID != 0 || doc.Checkpoint.SeqNo != 0 ||
		doc.Checkpoint.Snapshot.StartSeqNo != 0 || doc.Checkpoint.Snapshot.EndSeqNo != 0 {
		t.Fatalf("expected zeroed checkpoint values, got %+v", doc.Checkpoint)
	}
}
