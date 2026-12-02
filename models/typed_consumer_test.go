package models

import (
	"bytes"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/couchbase/gocbcore/v10"
)

func buildTestXattrSection(pairs [][2]string) []byte {
	out := make([]byte, 0, len(pairs)*16)
	for _, p := range pairs {
		pairLen := uint32(len(p[0]) + 1 + len(p[1]) + 1)
		out = binary.BigEndian.AppendUint32(out, pairLen)
		out = append(out, p[0]...)
		out = append(out, 0)
		out = append(out, p[1]...)
		out = append(out, 0)
	}
	return out
}

func TestEventOffsetRoundTrip(t *testing.T) {
	if got := EventOffsetFromOffset(nil); got != (EventOffset{}) {
		t.Fatalf("EventOffsetFromOffset(nil) = %+v, want zero", got)
	}

	noSnap := EventOffsetFromOffset(&Offset{VbUUID: 9, SeqNo: 42, LatestSeqNo: 100})
	if noSnap.StartSeqNo != 0 || noSnap.EndSeqNo != 0 || noSnap.VbUUID != 9 || noSnap.SeqNo != 42 || noSnap.LatestSeqNo != 100 {
		t.Fatalf("unexpected noSnap conversion: %+v", noSnap)
	}

	orig := EventOffset{
		StartSeqNo:  10,
		EndSeqNo:    25,
		VbUUID:      777,
		SeqNo:       18,
		LatestSeqNo: 99,
	}
	ptr := orig.ToOffset()
	if ptr.SnapshotMarker == nil || ptr.StartSeqNo != 10 || ptr.EndSeqNo != 25 ||
		ptr.VbUUID != 777 || ptr.SeqNo != 18 || ptr.LatestSeqNo != 99 {
		t.Fatalf("ToOffset() mismatch: %+v", ptr)
	}
	if back := EventOffsetFromOffset(ptr); back != orig {
		t.Fatalf("round trip = %+v, want %+v", back, orig)
	}
}

func TestAckToken_SingleUseAndConcurrentSafe(t *testing.T) {
	var nilTok *AckToken
	if nilTok.Valid() {
		t.Fatal("nil token should not be valid")
	}
	if _, _, _, ok := nilTok.Consume(); ok {
		t.Fatal("nil token Consume should fail")
	}

	off := EventOffset{StartSeqNo: 1, EndSeqNo: 10, VbUUID: 55, SeqNo: 7}
	tok := NewAckToken(12, off, true)
	if !tok.Valid() {
		t.Fatal("fresh token must be valid")
	}

	var won atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			vb, gotOff, inOSO, ok := tok.Consume()
			if ok {
				won.Add(1)
				if vb != 12 || gotOff != off || !inOSO {
					t.Errorf("unexpected consumed values: vb=%d off=%+v inOSO=%v", vb, gotOff, inOSO)
				}
			}
		}()
	}
	wg.Wait()

	if won.Load() != 1 {
		t.Fatalf("expected exactly 1 goroutine to consume token, got %d", won.Load())
	}
	if tok.Valid() {
		t.Fatal("consumed token must no longer be valid")
	}
}

func TestTypedEvents_XattrsAndAckToken(t *testing.T) {
	raw := buildTestXattrSection([][2]string{
		{"_sync", `{"rev":"1-a"}`},
		{"meta", `{"v":2}`},
	})

	mut := MutationEvent{
		DcpMutation: gocbcore.DcpMutation{VbID: 3, RevNo: 1, SeqNo: 11},
		Offset:      EventOffset{StartSeqNo: 1, EndSeqNo: 20, VbUUID: 88, SeqNo: 11},
	}
	if !mut.IsCreated() {
		t.Fatal("expected IsCreated=true for RevNo=1")
	}
	if mut.HasXattrs() || mut.XattrsMap() != nil {
		t.Fatal("expected no xattrs initially")
	}
	mut.SetRawXattrs(raw)
	mut.SetInOSOSnapshot(true)
	if !mut.HasXattrs() || mut.RawXattrsLen() != len(raw) || !bytes.Equal(mut.RawXattrs(), raw) {
		t.Fatal("raw xattrs accessors mismatch")
	}

	var seen []string
	mut.ForEachXattr(func(k, v []byte) bool {
		seen = append(seen, string(k)+"="+string(v))
		return true
	})
	if len(seen) != 2 || seen[0] != `_sync={"rev":"1-a"}` || seen[1] != `meta={"v":2}` {
		t.Fatalf("ForEachXattr = %v", seen)
	}

	// Early termination when callback returns false.
	count := 0
	mut.ForEachXattr(func(_, _ []byte) bool {
		count++
		return false
	})
	if count != 1 {
		t.Fatalf("expected early stop after 1 xattr, got %d", count)
	}

	m := mut.XattrsMap()
	if string(m["_sync"]) != `{"rev":"1-a"}` || string(m["meta"]) != `{"v":2}` {
		t.Fatalf("XattrsMap mismatch: %v", m)
	}

	tok := mut.AckToken()
	vb, off, inOSO, ok := tok.Consume()
	if !ok || vb != 3 || off.SeqNo != 11 || !inOSO {
		t.Fatalf("unexpected mutation AckToken: vb=%d off=%+v inOSO=%v ok=%v", vb, off, inOSO, ok)
	}

	del := DeletionEvent{
		DcpDeletion: gocbcore.DcpDeletion{VbID: 4, SeqNo: 12},
		Offset:      EventOffset{VbUUID: 88, SeqNo: 12},
	}
	del.SetRawXattrs(raw)
	del.SetInOSOSnapshot(false)
	if !del.HasXattrs() || del.RawXattrsLen() != len(raw) || !bytes.Equal(del.RawXattrs(), raw) || len(del.XattrsMap()) != 2 {
		t.Fatal("deletion xattrs helpers failed")
	}
	var delSeen []string
	del.ForEachXattr(func(k, v []byte) bool {
		delSeen = append(delSeen, string(k)+"="+string(v))
		return true
	})
	if len(delSeen) != 2 || delSeen[0] != `_sync={"rev":"1-a"}` {
		t.Fatalf("DeletionEvent.ForEachXattr = %v", delSeen)
	}
	delTok := del.AckToken()
	if vb, off, inOSO, ok := delTok.Consume(); !ok || vb != 4 || off.SeqNo != 12 || inOSO {
		t.Fatalf("unexpected deletion AckToken: vb=%d off=%+v inOSO=%v ok=%v", vb, off, inOSO, ok)
	}

	// Malformed raw xattr sections terminate safely and materializeRawXattrs returns nil.
	malformedSections := [][]byte{
		{0x01, 0x02},                              // truncated pair length (< 4 bytes)
		{0x00, 0x00, 0x00, 0x00},                  // zero pair length
		{0x00, 0x00, 0x00, 0x10, 0x61},            // pair length exceeds remaining bytes
		{0x00, 0x00, 0x00, 0x03, 0x00, 'v', 0x00}, // empty key (keyEnd == 0)
		{0x00, 0x00, 0x00, 0x03, 'k', 0x00, 'v'},  // value missing trailing NUL
	}
	for i, bad := range malformedSections {
		if m := materializeRawXattrs(bad); m != nil {
			t.Fatalf("case %d: expected nil map for malformed xattrs, got %v", i, m)
		}
	}

	exp := ExpirationEvent{
		DcpExpiration: gocbcore.DcpExpiration{VbID: 5, SeqNo: 13},
		Offset:        EventOffset{VbUUID: 88, SeqNo: 13},
	}
	exp.SetInOSOSnapshot(true)
	expTok := exp.AckToken()
	if vb, off, inOSO, ok := expTok.Consume(); !ok || vb != 5 || off.SeqNo != 13 || !inOSO {
		t.Fatalf("unexpected expiration AckToken: vb=%d off=%+v inOSO=%v ok=%v", vb, off, inOSO, ok)
	}
}
