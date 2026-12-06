package models

import (
	"bytes"
	"encoding/binary"
	"sync/atomic"
	"time"

	"github.com/couchbase/gocbcore/v10"
)

// EventOffset is a pointer-free value representation of a vBucket DCP offset
// and its enclosing snapshot marker, used on the zero-allocation TypedConsumer path.
type EventOffset struct {
	StartSeqNo  uint64
	EndSeqNo    uint64
	VbUUID      gocbcore.VbUUID
	SeqNo       uint64
	LatestSeqNo uint64
}

// ToOffset materializes a heap-allocated *Offset copy of this EventOffset.
func (o EventOffset) ToOffset() *Offset {
	return &Offset{
		SnapshotMarker: &SnapshotMarker{
			StartSeqNo: o.StartSeqNo,
			EndSeqNo:   o.EndSeqNo,
		},
		VbUUID:      o.VbUUID,
		SeqNo:       o.SeqNo,
		LatestSeqNo: o.LatestSeqNo,
	}
}

// EventOffsetFromOffset converts an *Offset into a pointer-free EventOffset value.
func EventOffsetFromOffset(off *Offset) EventOffset {
	if off == nil {
		return EventOffset{}
	}
	var startSeqNo, endSeqNo uint64
	if off.SnapshotMarker != nil {
		startSeqNo = off.StartSeqNo
		endSeqNo = off.EndSeqNo
	}
	return EventOffset{
		StartSeqNo:  startSeqNo,
		EndSeqNo:    endSeqNo,
		VbUUID:      off.VbUUID,
		SeqNo:       off.SeqNo,
		LatestSeqNo: off.LatestSeqNo,
	}
}

// AckToken identifies a single in-flight event for deferred/asynchronous
// acknowledgment on the zero-allocation TypedConsumer path. Obtain it via
// ev.AckToken() when returning false from OnMutation/OnDeletion/OnExpiration,
// and pass &token to EventAcknowledger.Ack once processing completes.
type AckToken struct {
	offset        EventOffset
	epoch         uint64
	valid         uint32
	vbID          uint16
	inOSOSnapshot bool
	hasEpoch      bool
}

// NewAckToken constructs an active AckToken for internal/testing use.
func NewAckToken(vbID uint16, offset EventOffset, inOSOSnapshot bool) AckToken {
	return AckToken{
		offset:        offset,
		valid:         1,
		vbID:          vbID,
		inOSOSnapshot: inOSOSnapshot,
	}
}

// NewAckTokenWithEpoch constructs an active AckToken bound to a specific
// pending-ack slot epoch so stale pre-reset/pre-reopen acks cannot match
// replayed events sharing the same (VbUUID, SeqNo).
func NewAckTokenWithEpoch(vbID uint16, offset EventOffset, inOSOSnapshot bool, epoch uint64) AckToken {
	return AckToken{
		offset:        offset,
		epoch:         epoch,
		valid:         1,
		vbID:          vbID,
		inOSOSnapshot: inOSOSnapshot,
		hasEpoch:      true,
	}
}

// Valid reports whether this token has not yet been acknowledged.
func (t *AckToken) Valid() bool {
	return t != nil && atomic.LoadUint32(&t.valid) == 1
}

// Consume atomically marks the token as consumed and returns its coordinates.
// Calling Consume more than once on the same token returns ok=false.
func (t *AckToken) Consume() (vbID uint16, offset EventOffset, inOSOSnapshot bool, ok bool) {
	vbID, offset, inOSOSnapshot, _, _, ok = t.ConsumeWithEpoch()
	return vbID, offset, inOSOSnapshot, ok
}

// ConsumeWithEpoch atomically marks the token as consumed and returns its
// coordinates along with its optional pending-ack epoch.
func (t *AckToken) ConsumeWithEpoch() (
	vbID uint16,
	offset EventOffset,
	inOSOSnapshot bool,
	epoch uint64,
	hasEpoch bool,
	ok bool,
) {
	if t == nil || !atomic.CompareAndSwapUint32(&t.valid, 1, 0) {
		return 0, EventOffset{}, false, 0, false, false
	}
	return t.vbID, t.offset, t.inOSOSnapshot, t.epoch, t.hasEpoch, true
}

// EventAcknowledger delivers deferred acknowledgments and manual checkpoint
// commits for TypedConsumer implementations.
type EventAcknowledger interface {
	Ack(token *AckToken)
	Commit()
}

// MutationEvent is a zero-allocation, value-embedded DCP mutation delivered to
// TypedConsumer.OnMutation.
//
// Lifetime: the pointer passed to OnMutation and all borrowed slices (Key, Value,
// and XATTR key/value slices yielded by ForEachXattr) are valid only until
// OnMutation returns. Callers that retain data past the callback must copy it.
type MutationEvent struct {
	gocbcore.DcpMutation
	EventTime      time.Time
	Offset         EventOffset
	ScopeName      string
	CollectionName string
	xattrRaw       []byte
	ackEpoch       uint64
	inOSOSnapshot  bool
	hasAckEpoch    bool
}

func (e *MutationEvent) IsCreated() bool {
	return e.RevNo == 1
}

func (e *MutationEvent) HasXattrs() bool {
	return len(e.xattrRaw) > 0
}

// ForEachXattr iterates over decoded XATTR key-value pairs with zero allocations.
// The key and value slices alias the event's backing buffer and are valid only
// during the callback. Return false to stop iteration early.
func (e *MutationEvent) ForEachXattr(fn func(key, value []byte) bool) {
	forEachRawXattr(e.xattrRaw, fn)
}

// XattrsMap materializes a freshly allocated copy of this event's XATTRs as a map.
func (e *MutationEvent) XattrsMap() map[string][]byte {
	return materializeRawXattrs(e.xattrRaw)
}

// SetRawXattrs attaches a validated raw Couchbase XATTR section (internal use).
func (e *MutationEvent) SetRawXattrs(raw []byte) {
	e.xattrRaw = raw
}

// RawXattrs returns the validated raw Couchbase XATTR section (internal use).
func (e *MutationEvent) RawXattrs() []byte {
	return e.xattrRaw
}

// RawXattrsLen returns the byte length of the raw XATTR section.
func (e *MutationEvent) RawXattrsLen() int {
	return len(e.xattrRaw)
}

// SetInOSOSnapshot records whether the event belongs to an OSO snapshot (internal use).
func (e *MutationEvent) SetInOSOSnapshot(inOSO bool) {
	e.inOSOSnapshot = inOSO
}

// SetAckEpoch binds the pending-ack epoch active at event delivery time (internal use).
func (e *MutationEvent) SetAckEpoch(epoch uint64) {
	e.ackEpoch = epoch
	e.hasAckEpoch = true
}

// AckToken returns a value token for deferred acknowledgment when OnMutation returns false.
func (e *MutationEvent) AckToken() AckToken {
	if e.hasAckEpoch {
		return NewAckTokenWithEpoch(e.VbID, e.Offset, e.inOSOSnapshot, e.ackEpoch)
	}
	return NewAckToken(e.VbID, e.Offset, e.inOSOSnapshot)
}

// DeletionEvent is a zero-allocation, value-embedded DCP deletion delivered to
// TypedConsumer.OnDeletion. Borrowed slices are valid only until OnDeletion returns.
type DeletionEvent struct {
	gocbcore.DcpDeletion
	EventTime      time.Time
	Offset         EventOffset
	ScopeName      string
	CollectionName string
	xattrRaw       []byte
	ackEpoch       uint64
	inOSOSnapshot  bool
	hasAckEpoch    bool
}

func (e *DeletionEvent) HasXattrs() bool {
	return len(e.xattrRaw) > 0
}

// ForEachXattr iterates over decoded XATTR key-value pairs with zero allocations.
func (e *DeletionEvent) ForEachXattr(fn func(key, value []byte) bool) {
	forEachRawXattr(e.xattrRaw, fn)
}

// XattrsMap materializes a freshly allocated copy of this event's XATTRs as a map.
func (e *DeletionEvent) XattrsMap() map[string][]byte {
	return materializeRawXattrs(e.xattrRaw)
}

// SetRawXattrs attaches a validated raw Couchbase XATTR section (internal use).
func (e *DeletionEvent) SetRawXattrs(raw []byte) {
	e.xattrRaw = raw
}

// RawXattrs returns the validated raw Couchbase XATTR section (internal use).
func (e *DeletionEvent) RawXattrs() []byte {
	return e.xattrRaw
}

// RawXattrsLen returns the byte length of the raw XATTR section.
func (e *DeletionEvent) RawXattrsLen() int {
	return len(e.xattrRaw)
}

// SetInOSOSnapshot records whether the event belongs to an OSO snapshot (internal use).
func (e *DeletionEvent) SetInOSOSnapshot(inOSO bool) {
	e.inOSOSnapshot = inOSO
}

// SetAckEpoch binds the pending-ack epoch active at event delivery time (internal use).
func (e *DeletionEvent) SetAckEpoch(epoch uint64) {
	e.ackEpoch = epoch
	e.hasAckEpoch = true
}

// AckToken returns a value token for deferred acknowledgment when OnDeletion returns false.
func (e *DeletionEvent) AckToken() AckToken {
	if e.hasAckEpoch {
		return NewAckTokenWithEpoch(e.VbID, e.Offset, e.inOSOSnapshot, e.ackEpoch)
	}
	return NewAckToken(e.VbID, e.Offset, e.inOSOSnapshot)
}

// ExpirationEvent is a zero-allocation, value-embedded DCP expiration delivered to
// TypedConsumer.OnExpiration. Borrowed slices are valid only until OnExpiration returns.
type ExpirationEvent struct {
	gocbcore.DcpExpiration
	EventTime      time.Time
	Offset         EventOffset
	ScopeName      string
	CollectionName string
	ackEpoch       uint64
	inOSOSnapshot  bool
	hasAckEpoch    bool
}

// SetInOSOSnapshot records whether the event belongs to an OSO snapshot (internal use).
func (e *ExpirationEvent) SetInOSOSnapshot(inOSO bool) {
	e.inOSOSnapshot = inOSO
}

// SetAckEpoch binds the pending-ack epoch active at event delivery time (internal use).
func (e *ExpirationEvent) SetAckEpoch(epoch uint64) {
	e.ackEpoch = epoch
	e.hasAckEpoch = true
}

// AckToken returns a value token for deferred acknowledgment when OnExpiration returns false.
func (e *ExpirationEvent) AckToken() AckToken {
	if e.hasAckEpoch {
		return NewAckTokenWithEpoch(e.VbID, e.Offset, e.inOSOSnapshot, e.ackEpoch)
	}
	return NewAckToken(e.VbID, e.Offset, e.inOSOSnapshot)
}

// TypedConsumer is an opt-in, zero-allocation DCP event consumer interface.
//
// Return true from OnMutation, OnDeletion, or OnExpiration to acknowledge the
// event synchronously with zero allocations. Return false to defer acknowledgment,
// capture ev.AckToken() before returning, and later pass &token to
// EventAcknowledger.Ack.
type TypedConsumer interface {
	OnMutation(ev *MutationEvent) bool
	OnDeletion(ev *DeletionEvent) bool
	OnExpiration(ev *ExpirationEvent) bool
}

// OffsetTracker is an optional zero-allocation offset callback interface that
// TypedConsumer implementations may implement to observe offset updates by value.
type OffsetTracker interface {
	TrackOffset(vbID uint16, offset EventOffset)
}

// AcknowledgerAware is an optional interface that TypedConsumer implementations
// may implement to receive an EventAcknowledger for deferred Ack and manual Commit.
type AcknowledgerAware interface {
	SetAcknowledger(ack EventAcknowledger)
}

func forEachRawXattr(section []byte, fn func(key, value []byte) bool) {
	for pos := 0; pos < len(section); {
		if len(section)-pos < 4 {
			return
		}
		pairLen := int(binary.BigEndian.Uint32(section[pos : pos+4]))
		pos += 4
		if pairLen <= 0 || pairLen > len(section)-pos {
			return
		}
		pair := section[pos : pos+pairLen]
		pos += pairLen

		keyEnd := bytes.IndexByte(pair, 0)
		if keyEnd <= 0 {
			return
		}
		valWithNul := pair[keyEnd+1:]
		if len(valWithNul) == 0 || valWithNul[len(valWithNul)-1] != 0 {
			return
		}
		key := pair[:keyEnd:keyEnd]
		val := valWithNul[: len(valWithNul)-1 : len(valWithNul)-1]
		if !fn(key, val) {
			return
		}
	}
}

func materializeRawXattrs(section []byte) map[string][]byte {
	if len(section) == 0 {
		return nil
	}
	out := make(map[string][]byte, 2)
	forEachRawXattr(section, func(key, val []byte) bool {
		valCopy := make([]byte, len(val))
		copy(valCopy, val)
		out[string(key)] = valCopy
		return true
	})
	if len(out) == 0 {
		return nil
	}
	return out
}
