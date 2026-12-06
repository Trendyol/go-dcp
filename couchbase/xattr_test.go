package couchbase

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/golang/snappy"
)

type xattrPair struct {
	key string
	val []byte
}

func buildRawXattrPayload(pairs []xattrPair, body []byte) []byte {
	var section bytes.Buffer
	for _, p := range pairs {
		pairLen := uint32(len(p.key) + 1 + len(p.val) + 1)
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], pairLen)
		section.Write(lenBuf[:])
		section.WriteString(p.key)
		section.WriteByte(0)
		section.Write(p.val)
		section.WriteByte(0)
	}

	var out bytes.Buffer
	var totalBuf [4]byte
	binary.BigEndian.PutUint32(totalBuf[:], uint32(section.Len()))
	out.Write(totalBuf[:])
	out.Write(section.Bytes())
	out.Write(body)
	return out.Bytes()
}

func assertParsedXattrs(t *testing.T, body []byte, xattrs map[string][]byte, dt uint8, wantBody []byte, pairs []xattrPair, wantDT uint8) {
	t.Helper()
	if dt != wantDT {
		t.Fatalf("datatype = %08b, want %08b", dt, wantDT)
	}
	if !bytes.Equal(body, wantBody) {
		t.Fatalf("body mismatch: got len=%d want len=%d", len(body), len(wantBody))
	}
	if len(xattrs) != len(pairs) {
		t.Fatalf("got %d xattrs, want %d", len(xattrs), len(pairs))
	}
	for _, p := range pairs {
		got, ok := xattrs[p.key]
		if !ok {
			t.Fatalf("missing xattr key %q", p.key)
		}
		if !bytes.Equal(got, p.val) {
			t.Fatalf("xattr %q = %x, want %x", p.key, got, p.val)
		}
	}
}

func TestDecodeDcpPayload_NonXattrModes(t *testing.T) {
	t.Run("uncompressed JSON fast path", func(t *testing.T) {
		raw := []byte(`{"id":1,"name":"widget"}`)
		body, xattrs, dt, err := decodeDcpPayload(raw, uint8(memd.DatatypeFlagJSON))
		if err != nil || xattrs != nil || dt != uint8(memd.DatatypeFlagJSON) || !bytes.Equal(body, raw) {
			t.Fatalf("unexpected fast-path result: body=%q xattrs=%v dt=%d err=%v", body, xattrs, dt, err)
		}
	})

	t.Run("compressed JSON without xattrs is decompressed cleanly", func(t *testing.T) {
		orig := bytes.Repeat([]byte(`{"compressible":"payload_value_1234567890"}`), 20)
		inDT := uint8(memd.DatatypeFlagJSON | memd.DatatypeFlagCompressed)
		body, xattrs, dt, err := decodeDcpPayload(snappy.Encode(nil, orig), inDT)
		if err != nil || xattrs != nil || dt != uint8(memd.DatatypeFlagJSON) || !bytes.Equal(body, orig) {
			t.Fatalf("unexpected compressed non-xattr result: len=%d xattrs=%v dt=%08b err=%v", len(body), xattrs, dt, err)
		}
	})

	t.Run("compressed empty value does not fail snappy decode", func(t *testing.T) {
		inDT := uint8(memd.DatatypeFlagJSON | memd.DatatypeFlagCompressed)
		body, xattrs, dt, err := decodeDcpPayload(nil, inDT)
		if err != nil || len(body) != 0 || xattrs != nil || dt != inDT {
			t.Fatalf("unexpected empty compressed result: body=%q xattrs=%v dt=%d err=%v", body, xattrs, dt, err)
		}
	})
}

func TestDecodeDcpPayload_XattrAndCompression(t *testing.T) {
	pairs := []xattrPair{
		{key: "_sync", val: []byte(`{"rev":"1-abc"}`)},
		{key: "meta", val: []byte(`{"source":"checkout","version":2}`)},
		{key: "empty", val: []byte{}},
		{key: "binary", val: []byte{0x01, 0x00, 0x02, 0xff}},
	}
	wantBody := bytes.Repeat([]byte(`{"hello":"couchbase","nested":{"ok":true}}`), 16)
	rawFramed := buildRawXattrPayload(pairs, wantBody)

	t.Run("uncompressed xattrs + JSON body", func(t *testing.T) {
		inDT := uint8(memd.DatatypeFlagXattrs | memd.DatatypeFlagJSON)
		body, xattrs, dt, err := decodeDcpPayload(rawFramed, inDT)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertParsedXattrs(t, body, xattrs, dt, wantBody, pairs, uint8(memd.DatatypeFlagJSON))
	})

	t.Run("snappy-compressed xattrs + JSON body decompresses before parsing xattrs", func(t *testing.T) {
		inDT := uint8(memd.DatatypeFlagXattrs | memd.DatatypeFlagCompressed | memd.DatatypeFlagJSON)
		body, xattrs, dt, err := decodeDcpPayload(snappy.Encode(nil, rawFramed), inDT)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertParsedXattrs(t, body, xattrs, dt, wantBody, pairs, uint8(memd.DatatypeFlagJSON))
	})

	t.Run("snappy-compressed xattrs + raw binary body", func(t *testing.T) {
		binBody := bytes.Repeat([]byte{0xDE, 0xAD, 0xBE, 0xEF, 0x00}, 64)
		rawBin := buildRawXattrPayload(pairs, binBody)
		inDT := uint8(memd.DatatypeFlagXattrs | memd.DatatypeFlagCompressed)
		body, xattrs, dt, err := decodeDcpPayload(snappy.Encode(nil, rawBin), inDT)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertParsedXattrs(t, body, xattrs, dt, binBody, pairs, 0)
	})
}

func TestDecodeDcpPayload_XattrEdgeCases(t *testing.T) {
	t.Run("xattr-only tombstone deletion yields nil body", func(t *testing.T) {
		tombstone := buildRawXattrPayload([]xattrPair{{key: "_sync", val: []byte(`{"deleted":true}`)}}, nil)
		inDT := uint8(memd.DatatypeFlagXattrs | memd.DatatypeFlagCompressed)
		body, xattrs, dt, err := decodeDcpPayload(snappy.Encode(nil, tombstone), inDT)
		if err != nil || body != nil || dt != 0 || string(xattrs["_sync"]) != `{"deleted":true}` {
			t.Fatalf("unexpected tombstone result: body=%q xattrs=%v dt=%08b err=%v", body, xattrs, dt, err)
		}
	})

	t.Run("empty payload with Xattrs flag clears flag safely", func(t *testing.T) {
		body, xattrs, dt, err := decodeDcpPayload(nil, uint8(memd.DatatypeFlagXattrs))
		if err != nil || body != nil || xattrs != nil || dt != 0 {
			t.Fatalf("unexpected result: body=%v xattrs=%v dt=%d err=%v", body, xattrs, dt, err)
		}
	})

	t.Run("zero-length xattr section returns clean body", func(t *testing.T) {
		raw := buildRawXattrPayload(nil, []byte(`{"only":"body"}`))
		body, xattrs, dt, err := decodeDcpPayload(raw, uint8(memd.DatatypeFlagXattrs|memd.DatatypeFlagJSON))
		if err != nil || xattrs != nil || string(body) != `{"only":"body"}` || dt != uint8(memd.DatatypeFlagJSON) {
			t.Fatalf("unexpected result: body=%q xattrs=%v dt=%d err=%v", body, xattrs, dt, err)
		}
	})

	t.Run("returned body and xattrs do not alias input buffer", func(t *testing.T) {
		buf := append([]byte(nil), buildRawXattrPayload([]xattrPair{{key: "k", val: []byte(`"v"`)}}, []byte(`{"a":1}`))...)
		body, xattrs, _, err := decodeDcpPayload(buf, uint8(memd.DatatypeFlagXattrs|memd.DatatypeFlagJSON))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		for i := range buf {
			buf[i] = 0xAA
		}
		if string(body) != `{"a":1}` || string(xattrs["k"]) != `"v"` {
			t.Fatalf("decoded slices aliased input buffer: body=%q xattr=%q", body, xattrs["k"])
		}
	})
}

type malformedXattrCase struct {
	wantErr error
	name    string
	payload []byte
	dt      uint8
}

func runMalformedXattrCases(t *testing.T, cases []malformedXattrCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, xattrs, dt, err := decodeDcpPayload(tc.payload, tc.dt)
			if err == nil {
				t.Fatalf("expected error, got nil (body=%x xattrs=%v dt=%d)", body, xattrs, dt)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want errors.Is(_, %v)", err, tc.wantErr)
			}
			if !bytes.Equal(body, tc.payload) || xattrs != nil || dt != tc.dt {
				t.Fatalf("expected original payload/dt on error, got body=%x xattrs=%v dt=%d", body, xattrs, dt)
			}
		})
	}
}

func TestDecodeDcpPayload_MalformedHeaders(t *testing.T) {
	dtXattr := uint8(memd.DatatypeFlagXattrs)
	dtBoth := uint8(memd.DatatypeFlagCompressed | memd.DatatypeFlagXattrs)

	runMalformedXattrCases(t, []malformedXattrCase{
		{name: "corrupt snappy", payload: []byte{0xff, 0xff, 0xff, 0xff}, dt: dtBoth},
		{name: "header < 4 bytes", payload: []byte{0x00, 0x01}, dt: dtXattr, wantErr: errMalformedXattrHeader},
		{
			name: "totalLen exceeds payload", payload: []byte{0x00, 0x00, 0x01, 0x00, 0x01, 0x02},
			dt: dtXattr, wantErr: errMalformedXattrHeader,
		},
		{
			name: "totalLen uint32 max", payload: []byte{0xff, 0xff, 0xff, 0xff, 0x00},
			dt: dtXattr, wantErr: errMalformedXattrHeader,
		},
	})
}

func TestDecodeDcpPayload_MalformedEntries(t *testing.T) {
	dtXattr := uint8(memd.DatatypeFlagXattrs)

	runMalformedXattrCases(t, []malformedXattrCase{
		{
			name: "truncated pairLen", payload: []byte{0x00, 0x00, 0x00, 0x02, 0x00, 0x01},
			dt: dtXattr, wantErr: errMalformedXattrEntry,
		},
		{
			name: "zero pairLen", payload: []byte{0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00},
			dt: dtXattr, wantErr: errMalformedXattrEntry,
		},
		{
			name: "pairLen exceeds section", payload: []byte{0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x10, 'a', 0},
			dt: dtXattr, wantErr: errMalformedXattrEntry,
		},
		{
			name: "empty key", payload: []byte{0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00},
			dt: dtXattr, wantErr: errMalformedXattrEntry,
		},
		{
			name: "missing key NUL", payload: []byte{0x00, 0x00, 0x00, 0x07, 0x00, 0x00, 0x00, 0x03, 'a', 'b', 'c'},
			dt: dtXattr, wantErr: errMalformedXattrEntry,
		},
		{
			name: "missing value NUL", payload: []byte{0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x04, 'k', 0x00, 'v', '1'},
			dt: dtXattr, wantErr: errMalformedXattrEntry,
		},
	})
}

func TestDecodeDcpPayloadZeroCopy_AndPool(t *testing.T) {
	pairs := []xattrPair{
		{key: "_sync", val: []byte(`{"rev":"1-abc"}`)},
		{key: "custom", val: []byte(`{"v":1}`)},
	}
	wantBody := []byte(`{"id":"doc-1","ok":true}`)
	rawFramed := buildRawXattrPayload(pairs, wantBody)
	compressedFramed := snappy.Encode(nil, rawFramed)
	dtBoth := uint8(memd.DatatypeFlagXattrs | memd.DatatypeFlagCompressed | memd.DatatypeFlagJSON)

	buf := AcquireSnappyBuffer()
	body, xattrSec, outDT, usedBuf, usedComp, err := decodeDcpPayloadZeroCopy(compressedFramed, dtBoth, *buf)
	if err != nil {
		t.Fatalf("decodeDcpPayloadZeroCopy error: %v", err)
	}
	if !usedComp || outDT != uint8(memd.DatatypeFlagJSON) || !bytes.Equal(body, wantBody) || len(xattrSec) == 0 {
		t.Fatalf("unexpected zero-copy decode result: usedComp=%v dt=%08b body=%q xattrLen=%d", usedComp, outDT, body, len(xattrSec))
	}
	*buf = usedBuf
	ReleaseSnappyBuffer(buf)

	// Reusing an already-sized buffer performs 0 heap allocations.
	scratch := make([]byte, 0, 1024)
	_, _, _, scratch, _, err = decodeDcpPayloadZeroCopy(compressedFramed, dtBoth, scratch)
	if err != nil {
		t.Fatalf("warmup decode error: %v", err)
	}
	allocs := testing.AllocsPerRun(50, func() {
		b, xs, dt, ub, uc, e := decodeDcpPayloadZeroCopy(compressedFramed, dtBoth, scratch)
		if e != nil || !uc || dt != uint8(memd.DatatypeFlagJSON) || len(b) != len(wantBody) || len(xs) == 0 {
			t.Fatalf("unexpected decode result in alloc check")
		}
		scratch = ub
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run for decodeDcpPayloadZeroCopy steady state, got %.2f", allocs)
	}

	// Oversized buffers are safely dropped instead of pinned in the pool.
	big := make([]byte, 0, maxPooledSnappyBufCap+1)
	ReleaseSnappyBuffer(&big)
	ReleaseSnappyBuffer(nil)

	// Malformed payload returns error and preserves input.
	if b, xs, dt, _, _, err := decodeDcpPayloadZeroCopy([]byte{0x00, 0x01}, uint8(memd.DatatypeFlagXattrs), nil); err == nil ||
		!bytes.Equal(b, []byte{0x00, 0x01}) || xs != nil || dt != uint8(memd.DatatypeFlagXattrs) {
		t.Fatalf("expected malformed error, got b=%x xs=%x dt=%d err=%v", b, xs, dt, err)
	}

	// Corrupted Snappy varint claiming ~4 GiB must be rejected before allocation (no OOM).
	oomVarint := []byte{0xff, 0xff, 0xff, 0xff, 0x0f}
	if _, _, _, err := decodeDcpPayload(oomVarint, uint8(memd.DatatypeFlagCompressed)); err == nil {
		t.Fatal("expected oversized snappy decoded length to be rejected in decodeDcpPayload")
	}
	if _, _, _, _, _, err := decodeDcpPayloadZeroCopy(oomVarint, uint8(memd.DatatypeFlagCompressed), nil); err == nil {
		t.Fatal("expected oversized snappy decoded length to be rejected in decodeDcpPayloadZeroCopy")
	}

	// internXattrKey covers all interned constants and non-interned fallback.
	for _, k := range []string{"_txn", "cbgo", "_sync", "_eventing", "$document", "other_key"} {
		if got := internXattrKey([]byte(k)); got != k {
			t.Fatalf("internXattrKey(%q) = %q", k, got)
		}
	}

	// Zero-copy edge cases: empty compressed/xattr payload, empty xattr section, empty body, and all malformed cases.
	body, xattrSec, outDT, _, usedComp, err = decodeDcpPayloadZeroCopy(nil, uint8(memd.DatatypeFlagXattrs), nil)
	if err != nil || body != nil || xattrSec != nil || usedComp || outDT != 0 {
		t.Fatalf("unexpected empty xattr zero-copy result: body=%v xattr=%v dt=%d err=%v", body, xattrSec, outDT, err)
	}
	emptyXattrWithBody := []byte{0, 0, 0, 0, 'o', 'k'}
	body, xattrSec, outDT, _, _, err = decodeDcpPayloadZeroCopy(emptyXattrWithBody, uint8(memd.DatatypeFlagXattrs), nil)
	if err != nil || xattrSec != nil || string(body) != "ok" || outDT != 0 {
		t.Fatalf("unexpected empty-section zero-copy result: body=%q xattr=%v dt=%d err=%v", body, xattrSec, outDT, err)
	}
	xattrOnly := buildRawXattrPayload([]xattrPair{{key: "_txn", val: []byte("1")}}, nil)
	body, xattrSec, _, _, _, err = decodeDcpPayloadZeroCopy(xattrOnly, uint8(memd.DatatypeFlagXattrs), nil)
	if err != nil || body != nil || len(xattrSec) == 0 {
		t.Fatalf("unexpected xattr-only zero-copy result: body=%v xattrLen=%d err=%v", body, len(xattrSec), err)
	}
	compressedPlain := snappy.Encode(nil, []byte(`{"k":1}`))
	body, xattrSec, outDT, _, usedComp, err = decodeDcpPayloadZeroCopy(
		compressedPlain, uint8(memd.DatatypeFlagCompressed|memd.DatatypeFlagJSON), nil,
	)
	if err != nil || !usedComp || xattrSec != nil || string(body) != `{"k":1}` || outDT != uint8(memd.DatatypeFlagJSON) {
		t.Fatalf("unexpected compressed-only zero-copy result: body=%q dt=%d err=%v", body, outDT, err)
	}
	// Malformed snappy + malformed xattr entries in splitAndValidateXattrs.
	badInputs := []struct {
		payload []byte
		dt      uint8
	}{
		{[]byte{0x04, 0xff, 0xff, 0xff, 0xff}, uint8(memd.DatatypeFlagCompressed)},
		{[]byte{0x00, 0x00, 0x01, 0x00, 0x01, 0x02}, uint8(memd.DatatypeFlagXattrs)},
		{[]byte{0x00, 0x00, 0x00, 0x02, 0x00, 0x01}, uint8(memd.DatatypeFlagXattrs)},
		{[]byte{0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00}, uint8(memd.DatatypeFlagXattrs)},
		{[]byte{0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00}, uint8(memd.DatatypeFlagXattrs)},
		{[]byte{0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x04, 'k', 0x00, 'v', '1'}, uint8(memd.DatatypeFlagXattrs)},
	}
	for i, tc := range badInputs {
		if _, _, _, _, _, err := decodeDcpPayloadZeroCopy(tc.payload, tc.dt, nil); err == nil {
			t.Fatalf("case %d: expected zero-copy decode error", i)
		}
	}
}

func FuzzDecodeDcpPayload(f *testing.F) {
	rawFramed := buildRawXattrPayload(
		[]xattrPair{{key: "_sync", val: []byte(`{"rev":"1"}`)}},
		[]byte(`{"id":1}`),
	)
	f.Add([]byte(nil), uint8(0))
	f.Add(rawFramed, uint8(memd.DatatypeFlagXattrs|memd.DatatypeFlagJSON))
	f.Add(snappy.Encode(nil, rawFramed), uint8(memd.DatatypeFlagXattrs|memd.DatatypeFlagCompressed|memd.DatatypeFlagJSON))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0x0f}, uint8(memd.DatatypeFlagCompressed))
	f.Add([]byte{0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00}, uint8(memd.DatatypeFlagXattrs))

	f.Fuzz(func(t *testing.T, payload []byte, dt uint8) {
		body1, _, outDT1, err1 := decodeDcpPayload(payload, dt)
		body2, xattrSec, outDT2, _, _, err2 := decodeDcpPayloadZeroCopy(payload, dt, nil)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("decoder error mismatch for dt=%08b: alloc=%v zeroCopy=%v", dt, err1, err2)
		}
		if err1 == nil {
			if outDT1 != outDT2 || !bytes.Equal(body1, body2) {
				t.Fatalf("decoder output mismatch for dt=%08b: outDT=(%d,%d) len=(%d,%d)",
					dt, outDT1, outDT2, len(body1), len(body2))
			}
			_ = xattrSec
		}
	})
}

func TestSnappyPoolBucketingMB74199AndCapClamp(t *testing.T) {
	// 1. Prime 256 KiB bucket and ensure small acquisition stays in 512 B bucket.
	big := make([]byte, 0, maxPooledSnappyBufCap)
	ReleaseSnappyBuffer(&big)
	small := AcquireSnappyBufferForSize(64)
	if cap(*small) != 512 {
		t.Fatalf("expected 512 B bucket for 64 B decodedSize, got cap=%d", cap(*small))
	}
	ReleaseSnappyBuffer(small)

	// 2. MB-74199 uncompressed XATTR-only payload with Compressed|Xattrs flags recovers cleanly.
	pair := append(append([]byte("_sync\x00"), []byte(`{"rev":1}`)...), 0)
	xattrPayload := make([]byte, 0, 8+len(pair))
	xattrPayload = append(xattrPayload, 0, 0, 0, byte(4+len(pair)))
	xattrPayload = append(xattrPayload, 0, 0, 0, byte(len(pair)))
	xattrPayload = append(xattrPayload, pair...)
	dt := uint8(memd.DatatypeFlagCompressed | memd.DatatypeFlagXattrs)

	body, xattrs, outDT, err := decodeDcpPayload(xattrPayload, dt)
	if err != nil || body != nil || outDT != 0 || string(xattrs["_sync"]) != `{"rev":1}` {
		t.Fatalf("decodeDcpPayload MB-74199 failed: body=%q xattrs=%v dt=%d err=%v", body, xattrs, outDT, err)
	}
	bodyZC, xsec, outDTZC, _, usedComp, errZC := decodeDcpPayloadZeroCopy(xattrPayload, dt, nil)
	if errZC != nil || bodyZC != nil || outDTZC != 0 || usedComp || len(xsec) == 0 {
		t.Fatalf("decodeDcpPayloadZeroCopy MB-74199 failed: body=%q len(xsec)=%d dt=%d usedComp=%v err=%v",
			bodyZC, len(xsec), outDTZC, usedComp, errZC)
	}

	// 3. decodeDcpPayloadZeroCopy clamps spare capacity on !hasXattrs return slice.
	compressed := snappy.Encode(nil, []byte("hello"))
	dst := make([]byte, 0, 4096)
	bodyC, _, _, _, usedC, errC := decodeDcpPayloadZeroCopy(compressed, uint8(memd.DatatypeFlagCompressed), dst)
	if errC != nil || !usedC || string(bodyC) != "hello" || cap(bodyC) != len(bodyC) {
		t.Fatalf("expected cap clamped to len(5), got len=%d cap=%d err=%v", len(bodyC), cap(bodyC), errC)
	}
}
