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
