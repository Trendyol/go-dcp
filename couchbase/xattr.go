package couchbase

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/golang/snappy"
)

const (
	// maxPooledSnappyBufCap bounds cached Snappy decode buffers so an occasional
	// multi-megabyte document does not stay pinned in sync.Pool or per-observer state.
	maxPooledSnappyBufCap = 256 * 1024
)

var (
	errMalformedXattrHeader = errors.New("malformed xattr section header")
	errMalformedXattrEntry  = errors.New("malformed xattr key-value entry")

	// snappyBufClassCaps partitions pooled Snappy decode buffers by size class so
	// small compressed documents do not pin 256 KiB backing arrays in prefetch queues.
	snappyBufClassCaps = [...]int{512, 4 * 1024, 16 * 1024, 64 * 1024, maxPooledSnappyBufCap}
	snappyBufPools     [len(snappyBufClassCaps)]sync.Pool

	xattrKeySync     = []byte("_sync")
	xattrKeyTxn      = []byte("_txn")
	xattrKeyEventing = []byte("_eventing")
	xattrKeyCbgo     = []byte("cbgo")
	xattrKeyDocument = []byte("$document")
)

func snappyPoolIndexForSize(size int) int {
	for i, classCap := range snappyBufClassCaps {
		if size <= classCap {
			return i
		}
	}
	return -1
}

// AcquireSnappyBuffer returns a pooled 4 KiB scratch buffer for Snappy decompression.
func AcquireSnappyBuffer() *[]byte {
	return AcquireSnappyBufferForSize(4 * 1024)
}

// AcquireSnappyBufferForSize returns a pooled scratch buffer sized to the smallest
// bucket fitting decodedSize (or a fresh slice when decodedSize exceeds the max pool cap).
func AcquireSnappyBufferForSize(decodedSize int) *[]byte {
	if decodedSize <= 0 {
		decodedSize = snappyBufClassCaps[0]
	}
	idx := snappyPoolIndexForSize(decodedSize)
	if idx < 0 {
		b := make([]byte, 0, min(decodedSize, maxDecodedDcpPayloadSize))
		return &b
	}
	if buf, ok := snappyBufPools[idx].Get().(*[]byte); ok && buf != nil {
		return buf
	}
	b := make([]byte, 0, snappyBufClassCaps[idx])
	return &b
}

func snappyPoolIndexForCap(c int) int {
	for i := len(snappyBufClassCaps) - 1; i >= 0; i-- {
		if c >= snappyBufClassCaps[i] {
			return i
		}
	}
	return -1
}

// ReleaseSnappyBuffer returns a Snappy scratch buffer to the largest size-class
// pool whose capacity does not exceed cap(*buf) (preventing undersized pooling).
func ReleaseSnappyBuffer(buf *[]byte) {
	if buf == nil || cap(*buf) == 0 || cap(*buf) > maxPooledSnappyBufCap {
		return
	}
	idx := snappyPoolIndexForCap(cap(*buf))
	if idx < 0 {
		return
	}
	*buf = (*buf)[:0]
	snappyBufPools[idx].Put(buf)
}

func internXattrKey(b []byte) string {
	switch len(b) {
	case 4:
		if bytes.Equal(b, xattrKeyTxn) {
			return "_txn"
		}
		if bytes.Equal(b, xattrKeyCbgo) {
			return "cbgo"
		}
	case 5:
		if bytes.Equal(b, xattrKeySync) {
			return "_sync"
		}
	case 9:
		if bytes.Equal(b, xattrKeyEventing) {
			return "_eventing"
		}
		if bytes.Equal(b, xattrKeyDocument) {
			return "$document"
		}
	}
	return string(b)
}

// decodeDcpPayload normalizes a DCP_MUTATION or DCP_DELETION payload across all
// combinations of Snappy compression and XATTR framing:
//
//  1. Fast path: when neither Compressed nor Xattrs datatype flags are set, returns
//     the original slice untouched with zero allocations.
//  2. Compression: when DatatypeFlagCompressed is set and value is non-empty,
//     Snappy-decompresses the entire value first and clears DatatypeFlagCompressed.
//     In Couchbase's binary protocol, when both XATTR and SNAPPY flags are set,
//     the entire [xattr_section || body] payload is compressed as a single Snappy
//     block, so decompression must always precede XATTR parsing.
//     Empty compressed payloads (e.g. NoValueWithUnderlyingDatatype) skip Snappy
//     decoding to avoid failing on empty input.
//  3. XATTRs: when DatatypeFlagXattrs is set, parses the leading XATTR section
//     ([4B BE totalXattrLen] followed by [4B BE pairLen][key\0][val\0] entries),
//     extracts the remaining bytes as the clean document body, and clears
//     DatatypeFlagXattrs so consumers reading event.Value receive only body bytes.
const maxDecodedDcpPayloadSize = 32 * 1024 * 1024

func validateSnappyDecodedLen(payload []byte) error {
	decodedLen, err := snappy.DecodedLen(payload)
	if err != nil {
		return fmt.Errorf("snappy decoded length: %w", err)
	}
	if decodedLen < 0 || decodedLen > maxDecodedDcpPayloadSize {
		return fmt.Errorf("snappy decoded payload length %d exceeds limit %d", decodedLen, maxDecodedDcpPayloadSize)
	}
	return nil
}

// isDcpXATTROnly reports whether data is an already-uncompressed XATTR-only DCP
// payload whose DatatypeFlagCompressed bit was erroneously left set (MB-74199).
func isDcpXATTROnly(data []byte) bool {
	if len(data) < 4 {
		return false
	}
	totalLen := binary.BigEndian.Uint32(data[:4])
	if uint64(4)+uint64(totalLen) != uint64(len(data)) {
		return false
	}
	_, rawBody, err := splitAndValidateXattrs(data)
	return err == nil && len(rawBody) == 0
}

func decodeDcpPayload(value []byte, datatype uint8) ([]byte, map[string][]byte, uint8, error) {
	isCompressed := (datatype & uint8(memd.DatatypeFlagCompressed)) != 0
	hasXattrs := (datatype & uint8(memd.DatatypeFlagXattrs)) != 0

	if !isCompressed && !hasXattrs {
		return value, nil, datatype, nil
	}

	outDatatype := datatype
	payload := value
	decompressed := false

	if isCompressed && len(payload) > 0 {
		decoded, err := decompressSnappyPayload(payload)
		if err != nil {
			if hasXattrs && isDcpXATTROnly(payload) {
				outDatatype &^= uint8(memd.DatatypeFlagCompressed)
			} else {
				return value, nil, datatype, err
			}
		} else {
			payload = decoded
			decompressed = true
			outDatatype &^= uint8(memd.DatatypeFlagCompressed)
		}
	}

	if !hasXattrs {
		return payload, nil, outDatatype, nil
	}

	if len(payload) == 0 {
		outDatatype &^= uint8(memd.DatatypeFlagXattrs)
		return nil, nil, outDatatype, nil
	}

	// When Snappy already allocated a fresh buffer, sub-slicing avoids a second copy
	// while still never aliasing the caller's original input slice.
	xattrs, body, err := parseXattrs(payload, !decompressed)
	if err != nil {
		return value, nil, datatype, err
	}

	outDatatype &^= uint8(memd.DatatypeFlagXattrs)
	return body, xattrs, outDatatype, nil
}

func decompressSnappyPayload(payload []byte) ([]byte, error) {
	if err := validateSnappyDecodedLen(payload); err != nil {
		return nil, fmt.Errorf("snappy decode dcp payload: %w", err)
	}
	decoded, err := snappy.Decode(nil, payload)
	if err != nil {
		return nil, fmt.Errorf("snappy decode dcp payload: %w", err)
	}
	return decoded, nil
}

func decompressSnappyPayloadInto(dst, payload []byte) ([]byte, error) {
	if err := validateSnappyDecodedLen(payload); err != nil {
		return nil, fmt.Errorf("snappy decode dcp payload: %w", err)
	}
	decoded, err := snappy.Decode(dst[:cap(dst)], payload)
	if err != nil {
		return nil, fmt.Errorf("snappy decode dcp payload: %w", err)
	}
	return decoded, nil
}

// decodeDcpPayloadZeroCopy decodes Snappy compression into dst (reusing its capacity
// when sufficient) and splits XATTR framing in-place without allocating maps or copying
// value/body slices. The returned body and xattrSection alias either value (when
// uncompressed) or the returned usedBuf (when compressed).
func decodeDcpPayloadZeroCopy(
	value []byte,
	datatype uint8,
	dst []byte,
) (body []byte, xattrSection []byte, outDatatype uint8, usedBuf []byte, usedCompression bool, err error) {
	isCompressed := (datatype & uint8(memd.DatatypeFlagCompressed)) != 0
	hasXattrs := (datatype & uint8(memd.DatatypeFlagXattrs)) != 0

	if !isCompressed && !hasXattrs {
		return value, nil, datatype, dst, false, nil
	}

	outDatatype = datatype
	payload := value
	usedBuf = dst

	if isCompressed && len(payload) > 0 {
		decoded, decErr := decompressSnappyPayloadInto(dst, payload)
		if decErr != nil {
			if hasXattrs && isDcpXATTROnly(payload) {
				outDatatype &^= uint8(memd.DatatypeFlagCompressed)
			} else {
				return value, nil, datatype, dst, false, decErr
			}
		} else {
			payload = decoded
			usedBuf = decoded
			usedCompression = true
			outDatatype &^= uint8(memd.DatatypeFlagCompressed)
		}
	}

	if !hasXattrs {
		return payload[:len(payload):len(payload)], nil, outDatatype, usedBuf, usedCompression, nil
	}

	if len(payload) == 0 {
		outDatatype &^= uint8(memd.DatatypeFlagXattrs)
		return nil, nil, outDatatype, usedBuf, usedCompression, nil
	}

	xattrSec, rawBody, splitErr := splitAndValidateXattrs(payload)
	if splitErr != nil {
		return value, nil, datatype, usedBuf, false, splitErr
	}

	outDatatype &^= uint8(memd.DatatypeFlagXattrs)
	return rawBody, xattrSec, outDatatype, usedBuf, usedCompression, nil
}

func splitAndValidateXattrs(data []byte) ([]byte, []byte, error) {
	if len(data) < 4 {
		return nil, nil, fmt.Errorf("%w: payload length %d < 4", errMalformedXattrHeader, len(data))
	}

	totalLen := binary.BigEndian.Uint32(data[:4])
	bodyOffset := uint64(4) + uint64(totalLen)
	if bodyOffset > uint64(len(data)) {
		return nil, nil, fmt.Errorf("%w: xattr length %d exceeds payload length %d", errMalformedXattrHeader, totalLen, len(data)-4)
	}

	xattrSection := data[4:bodyOffset:bodyOffset]
	for pos := 0; pos < len(xattrSection); {
		if len(xattrSection)-pos < 4 {
			return nil, nil, fmt.Errorf("%w: truncated pair length at offset %d", errMalformedXattrEntry, pos)
		}

		pairLen := binary.BigEndian.Uint32(xattrSection[pos : pos+4])
		pos += 4
		if pairLen == 0 || uint64(pairLen) > uint64(len(xattrSection)-pos) {
			return nil, nil, fmt.Errorf("%w: invalid pair length %d at offset %d", errMalformedXattrEntry, pairLen, pos-4)
		}

		pair := xattrSection[pos : pos+int(pairLen)]
		pos += int(pairLen)

		keyEnd := bytes.IndexByte(pair, 0)
		if keyEnd <= 0 {
			return nil, nil, fmt.Errorf("%w: missing or empty xattr key", errMalformedXattrEntry)
		}

		valWithNul := pair[keyEnd+1:]
		if len(valWithNul) == 0 || valWithNul[len(valWithNul)-1] != 0 {
			return nil, nil, fmt.Errorf("%w: missing value NUL terminator for key %q", errMalformedXattrEntry, string(pair[:keyEnd]))
		}
	}

	if len(xattrSection) == 0 {
		xattrSection = nil
	}
	rawBody := data[bodyOffset:len(data):len(data)]
	if len(rawBody) == 0 {
		return xattrSection, nil, nil
	}
	return xattrSection, rawBody, nil
}

// parseXattrs decodes a decompressed Couchbase XATTR-framed payload into a map of
// xattr key -> value bytes and the trailing document body bytes (nil when empty).
func parseXattrs(data []byte, copySlices bool) (map[string][]byte, []byte, error) {
	if len(data) < 4 {
		return nil, nil, fmt.Errorf("%w: payload length %d < 4", errMalformedXattrHeader, len(data))
	}

	totalLen := binary.BigEndian.Uint32(data[:4])
	bodyOffset := uint64(4) + uint64(totalLen)
	if bodyOffset > uint64(len(data)) {
		return nil, nil, fmt.Errorf("%w: xattr length %d exceeds payload length %d", errMalformedXattrHeader, totalLen, len(data)-4)
	}

	xattrSection := data[4:bodyOffset:bodyOffset]
	var xattrs map[string][]byte
	if len(xattrSection) > 0 {
		xattrs = make(map[string][]byte, 2)
		for pos := 0; pos < len(xattrSection); {
			if len(xattrSection)-pos < 4 {
				return nil, nil, fmt.Errorf("%w: truncated pair length at offset %d", errMalformedXattrEntry, pos)
			}

			pairLen := binary.BigEndian.Uint32(xattrSection[pos : pos+4])
			pos += 4
			if pairLen == 0 || uint64(pairLen) > uint64(len(xattrSection)-pos) {
				return nil, nil, fmt.Errorf("%w: invalid pair length %d at offset %d", errMalformedXattrEntry, pairLen, pos-4)
			}

			pair := xattrSection[pos : pos+int(pairLen)]
			pos += int(pairLen)

			keyEnd := bytes.IndexByte(pair, 0)
			if keyEnd <= 0 {
				return nil, nil, fmt.Errorf("%w: missing or empty xattr key", errMalformedXattrEntry)
			}

			valWithNul := pair[keyEnd+1:]
			if len(valWithNul) == 0 || valWithNul[len(valWithNul)-1] != 0 {
				return nil, nil, fmt.Errorf("%w: missing value NUL terminator for key %q", errMalformedXattrEntry, string(pair[:keyEnd]))
			}

			key := internXattrKey(pair[:keyEnd])
			rawVal := valWithNul[: len(valWithNul)-1 : len(valWithNul)-1]
			if copySlices {
				valCopy := make([]byte, len(rawVal))
				copy(valCopy, rawVal)
				xattrs[key] = valCopy
			} else {
				xattrs[key] = rawVal
			}
		}
	}

	rawBody := data[bodyOffset:len(data):len(data)]
	if len(rawBody) == 0 {
		return xattrs, nil, nil
	}
	if !copySlices {
		return xattrs, rawBody, nil
	}

	bodyCopy := make([]byte, len(rawBody))
	copy(bodyCopy, rawBody)
	return xattrs, bodyCopy, nil
}
