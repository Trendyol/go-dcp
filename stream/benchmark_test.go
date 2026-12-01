package stream

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/golang/snappy"
)

type benchLegacyConsumer struct {
	count atomic.Uint64
}

func (c *benchLegacyConsumer) ConsumeEvent(ctx *models.ListenerContext) {
	c.count.Add(1)
	ctx.Ack()
}

func (c *benchLegacyConsumer) TrackOffset(_ uint16, _ *models.Offset) {}

type benchTypedConsumer struct {
	ack        models.EventAcknowledger
	count      atomic.Uint64
	xattrBytes atomic.Uint64
	deferAck   bool
	tokens     []models.AckToken
	target     uint64
	doneOnce   sync.Once
	doneCh     chan struct{}
}

func (c *benchTypedConsumer) SetAcknowledger(ack models.EventAcknowledger) {
	c.ack = ack
}

func (c *benchTypedConsumer) TrackOffset(_ uint16, _ models.EventOffset) {}

func (c *benchTypedConsumer) OnMutation(ev *models.MutationEvent) bool {
	if ev.HasXattrs() {
		ev.ForEachXattr(func(k, v []byte) bool {
			c.xattrBytes.Add(uint64(len(k) + len(v)))
			return true
		})
	}
	if c.deferAck {
		c.tokens = append(c.tokens, ev.AckToken())
		c.count.Add(1)
		return false
	}
	n := c.count.Add(1)
	if c.doneCh != nil && n == c.target {
		c.doneOnce.Do(func() { close(c.doneCh) })
	}
	return true
}

func (c *benchTypedConsumer) OnDeletion(ev *models.DeletionEvent) bool {
	if ev.HasXattrs() {
		ev.ForEachXattr(func(k, v []byte) bool {
			c.xattrBytes.Add(uint64(len(k) + len(v)))
			return true
		})
	}
	c.count.Add(1)
	return true
}

func (c *benchTypedConsumer) OnExpiration(_ *models.ExpirationEvent) bool {
	c.count.Add(1)
	return true
}

type benchNoopCheckpoint struct{}

func (*benchNoopCheckpoint) Save() {}
func (*benchNoopCheckpoint) Load() (*wrapper.ConcurrentSwissMap[uint16, *models.Offset], *wrapper.ConcurrentSwissMap[uint16, bool], bool) {
	return nil, nil, false
}
func (*benchNoopCheckpoint) Clear()                       {}
func (*benchNoopCheckpoint) StartSchedule()               {}
func (*benchNoopCheckpoint) StopSchedule()                {}
func (*benchNoopCheckpoint) GetMetric() *CheckpointMetric { return &CheckpointMetric{} }

func buildBenchXattrCompressedPayload() []byte {
	key := []byte("_sync")
	val := []byte(`{"rev":"1-abc"}`)
	pairLen := uint32(len(key) + 1 + len(val) + 1)

	body := []byte(`{"id":"order-12345","status":"created","amount":199.95,"currency":"USD"}`)
	totalXattrLen := uint32(4) + pairLen
	buf := make([]byte, 0, 4+int(totalXattrLen)+len(body))
	buf = binary.BigEndian.AppendUint32(buf, totalXattrLen)
	buf = binary.BigEndian.AppendUint32(buf, pairLen)
	buf = append(buf, key...)
	buf = append(buf, 0)
	buf = append(buf, val...)
	buf = append(buf, 0)
	buf = append(buf, body...)
	return snappy.Encode(nil, buf)
}

func newBenchStream(consumer models.Consumer, typed models.TypedConsumer, prefetch bool) (*stream, couchbase.Observer, *eventDispatcher) {
	cfg := &config.Dcp{
		ScopeName:       "_default",
		CollectionNames: []string{"_default"},
	}
	cfg.RollbackMitigation.Disabled = true
	cfg.Dcp.Prefetch.Enabled = prefetch
	cfg.Dcp.Prefetch.Workers = 2
	cfg.Dcp.Prefetch.BufferSize = 16 * 1024 * 1024

	manifest := &gocbcore.Manifest{
		UID: 1,
		Scopes: []gocbcore.ManifestScope{
			{
				UID:  0,
				Name: "_default",
				Collections: []gocbcore.ManifestCollection{
					{UID: 0, Name: "_default"},
				},
			},
		},
	}
	reg, err := couchbase.NewCollectionRegistry(cfg, manifest, nil)
	if err != nil {
		panic(err)
	}

	tc := tracing.NewTracerComponent()
	s := &stream{
		config:             cfg,
		consumer:           consumer,
		typedConsumer:      typed,
		collectionRegistry: reg,
		collectionIDs:      map[uint32]string{0: "_default"},
		vbIDRange:          &models.VbIDRange{Start: 0, End: 1023},
		offsets:            wrapper.CreateConcurrentSwissMap[uint16, *models.Offset](1024),
		dirtyOffsets:       wrapper.CreateConcurrentSwissMap[uint16, bool](1024),
		observers:          wrapper.CreateConcurrentSwissMap[uint16, couchbase.Observer](1024),
		checkpoint:         &benchNoopCheckpoint{},
		tracerComponent:    tc,
		pendingAcks:        newPendingAckState(),
		lifecycle:          newStreamLifecycle(),
	}
	s.checkpointSaveFn = s.checkpoint.Save
	s.offsets.Store(300, &models.Offset{
		SnapshotMarker: &models.SnapshotMarker{},
		VbUUID:         42,
	})
	if typed != nil {
		s.offsetTable = initOffsetTable(1024, s.offsets, s.dirtyOffsets)
		if ot, ok := typed.(models.OffsetTracker); ok {
			s.offsetTracker = ot
		}
		if aa, ok := typed.(models.AcknowledgerAware); ok {
			aa.SetAcknowledger(&streamAcknowledger{s: s})
		}
	}

	var disp *eventDispatcher
	listenFn := s.listen
	if prefetch {
		disp = newEventDispatcher(2, 16*1024*1024, s.listen, s.listenEnd)
		listenFn = func(args models.ListenerArgs) { disp.enqueueEvent(args) }
	}

	obs := couchbase.NewObserver(
		cfg,
		300,
		0,
		listenFn,
		func(models.DcpStreamEndContext) {},
		s.collectionIDs,
		tc,
	)
	if regSetter, ok := obs.(couchbase.CollectionRegistryAware); ok {
		regSetter.SetCollectionRegistry(reg)
	}
	if typed != nil {
		if typedSetter, ok := obs.(couchbase.TypedEventHandlersSetter); ok {
			if disp != nil {
				disp.setTypedHandlers(s.handleTypedMutation, s.handleTypedDeletion, s.handleTypedExpiration)
				typedSetter.SetTypedEventHandlers(couchbase.TypedEventHandlers{
					OnMutation: func(ev *models.MutationEvent, inOSO bool, snappyBuf *[]byte) {
						disp.enqueueTypedMutation(ev, inOSO, snappyBuf)
					},
					OnDeletion: func(ev *models.DeletionEvent, inOSO bool, snappyBuf *[]byte) {
						disp.enqueueTypedDeletion(ev, inOSO, snappyBuf)
					},
					OnExpiration: func(ev *models.ExpirationEvent, inOSO bool) {
						disp.enqueueTypedExpiration(ev, inOSO)
					},
					PoolSnappy: true,
				})
			} else {
				typedSetter.SetTypedEventHandlers(couchbase.TypedEventHandlers{
					OnMutation: func(ev *models.MutationEvent, inOSO bool, _ *[]byte) {
						s.handleTypedMutation(ev, inOSO)
					},
					OnDeletion: func(ev *models.DeletionEvent, inOSO bool, _ *[]byte) {
						s.handleTypedDeletion(ev, inOSO)
					},
					OnExpiration: func(ev *models.ExpirationEvent, inOSO bool) {
						s.handleTypedExpiration(ev, inOSO)
					},
					PoolSnappy: false,
				})
			}
		}
	}

	obs.SetVbUUID(42)
	s.observers.Store(300, obs)
	obs.SnapshotMarker(models.DcpSnapshotMarker{
		VbID:       300,
		StartSeqNo: 1,
		EndSeqNo:   ^uint64(0),
	})

	return s, obs, disp
}

func BenchmarkLegacyConsumer_MutationDirect(b *testing.B) {
	consumer := &benchLegacyConsumer{}
	_, obs, _ := newBenchStream(consumer, nil, false)

	key := []byte("order::1234567890")
	val := []byte(`{"id":"order-12345","status":"created","amount":199.95,"currency":"USD"}`)
	cas := uint64(time.Now().UnixNano())

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		obs.Mutation(gocbcore.DcpMutation{
			SeqNo:        uint64(i + 1),
			RevNo:        1,
			Cas:          cas,
			Datatype:     uint8(memd.DatatypeFlagJSON),
			VbID:         300,
			CollectionID: 0,
			Key:          key,
			Value:        val,
		})
	}
	b.StopTimer()
	if consumer.count.Load() != uint64(b.N) {
		b.Fatalf("consumed %d, want %d", consumer.count.Load(), b.N)
	}
}

func BenchmarkLegacyConsumer_MutationXattrCompressed(b *testing.B) {
	consumer := &benchLegacyConsumer{}
	_, obs, _ := newBenchStream(consumer, nil, false)

	key := []byte("order::1234567890")
	raw := buildBenchXattrCompressedPayload()
	cas := uint64(time.Now().UnixNano())
	dt := uint8(memd.DatatypeFlagJSON | memd.DatatypeFlagCompressed | memd.DatatypeFlagXattrs)

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		obs.Mutation(gocbcore.DcpMutation{
			SeqNo:        uint64(i + 1),
			RevNo:        1,
			Cas:          cas,
			Datatype:     dt,
			VbID:         300,
			CollectionID: 0,
			Key:          key,
			Value:        raw,
		})
	}
	b.StopTimer()
	if consumer.count.Load() != uint64(b.N) {
		b.Fatalf("consumed %d, want %d", consumer.count.Load(), b.N)
	}
}

func BenchmarkLegacyConsumer_MutationPrefetch(b *testing.B) {
	consumer := &benchLegacyConsumer{}
	target := uint64(b.N)
	var doneOnce sync.Once
	doneCh := make(chan struct{})
	wrapped := &asyncTestConsumer{
		onEvent: func(ctx *models.ListenerContext) {
			ctx.Ack()
			if consumer.count.Add(1) == target {
				doneOnce.Do(func() { close(doneCh) })
			}
		},
	}
	_, obs, disp := newBenchStream(wrapped, nil, true)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	key := []byte("order::1234567890")
	val := []byte(`{"id":"order-12345","status":"created","amount":199.95,"currency":"USD"}`)
	cas := uint64(time.Now().UnixNano())

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		obs.Mutation(gocbcore.DcpMutation{
			SeqNo:        uint64(i + 1),
			RevNo:        1,
			Cas:          cas,
			Datatype:     uint8(memd.DatatypeFlagJSON),
			VbID:         300,
			CollectionID: 0,
			Key:          key,
			Value:        val,
		})
	}
	if b.N > 0 {
		<-doneCh
	}
	b.StopTimer()
}

func BenchmarkTypedConsumer_MutationDirect(b *testing.B) {
	consumer := &benchTypedConsumer{}
	_, obs, _ := newBenchStream(nil, consumer, false)

	key := []byte("order::1234567890")
	val := []byte(`{"id":"order-12345","status":"created","amount":199.95,"currency":"USD"}`)
	cas := uint64(time.Now().UnixNano())

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		obs.Mutation(gocbcore.DcpMutation{
			SeqNo:        uint64(i + 1),
			RevNo:        1,
			Cas:          cas,
			Datatype:     uint8(memd.DatatypeFlagJSON),
			VbID:         300,
			CollectionID: 0,
			Key:          key,
			Value:        val,
		})
	}
	b.StopTimer()
	if consumer.count.Load() != uint64(b.N) {
		b.Fatalf("consumed %d, want %d", consumer.count.Load(), b.N)
	}
}

func BenchmarkTypedConsumer_MutationXattrCompressed(b *testing.B) {
	consumer := &benchTypedConsumer{}
	_, obs, _ := newBenchStream(nil, consumer, false)

	key := []byte("order::1234567890")
	raw := buildBenchXattrCompressedPayload()
	cas := uint64(time.Now().UnixNano())
	dt := uint8(memd.DatatypeFlagJSON | memd.DatatypeFlagCompressed | memd.DatatypeFlagXattrs)

	// Warm the per-observer Snappy scratch buffer once before measuring steady state.
	obs.Mutation(gocbcore.DcpMutation{
		SeqNo:        1,
		RevNo:        1,
		Cas:          cas,
		Datatype:     dt,
		VbID:         300,
		CollectionID: 0,
		Key:          key,
		Value:        raw,
	})
	consumer.count.Store(0)

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		obs.Mutation(gocbcore.DcpMutation{
			SeqNo:        uint64(i + 2),
			RevNo:        1,
			Cas:          cas,
			Datatype:     dt,
			VbID:         300,
			CollectionID: 0,
			Key:          key,
			Value:        raw,
		})
	}
	b.StopTimer()
	if consumer.count.Load() != uint64(b.N) {
		b.Fatalf("consumed %d, want %d", consumer.count.Load(), b.N)
	}
}

func BenchmarkTypedConsumer_MutationPrefetch(b *testing.B) {
	consumer := &benchTypedConsumer{
		target: uint64(b.N),
		doneCh: make(chan struct{}),
	}
	_, obs, disp := newBenchStream(nil, consumer, true)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	key := []byte("order::1234567890")
	val := []byte(`{"id":"order-12345","status":"created","amount":199.95,"currency":"USD"}`)
	cas := uint64(time.Now().UnixNano())

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		obs.Mutation(gocbcore.DcpMutation{
			SeqNo:        uint64(i + 1),
			RevNo:        1,
			Cas:          cas,
			Datatype:     uint8(memd.DatatypeFlagJSON),
			VbID:         300,
			CollectionID: 0,
			Key:          key,
			Value:        val,
		})
	}
	if b.N > 0 {
		<-consumer.doneCh
	}
	b.StopTimer()
}

func BenchmarkTypedConsumer_MutationPrefetchXattrCompressed(b *testing.B) {
	consumer := &benchTypedConsumer{
		target: uint64(b.N),
		doneCh: make(chan struct{}),
	}
	_, obs, disp := newBenchStream(nil, consumer, true)
	defer func() {
		disp.abort()
		disp.wait()
	}()

	key := []byte("order::1234567890")
	raw := buildBenchXattrCompressedPayload()
	cas := uint64(time.Now().UnixNano())
	dt := uint8(memd.DatatypeFlagJSON | memd.DatatypeFlagCompressed | memd.DatatypeFlagXattrs)

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		obs.Mutation(gocbcore.DcpMutation{
			SeqNo:        uint64(i + 1),
			RevNo:        1,
			Cas:          cas,
			Datatype:     dt,
			VbID:         300,
			CollectionID: 0,
			Key:          key,
			Value:        raw,
		})
	}
	if b.N > 0 {
		<-consumer.doneCh
	}
	b.StopTimer()
}

func BenchmarkTypedConsumer_AsyncDeferredAck(b *testing.B) {
	consumer := &benchTypedConsumer{
		deferAck: true,
		tokens:   make([]models.AckToken, 0, 64),
	}
	_, obs, _ := newBenchStream(nil, consumer, false)

	key := []byte("order::1234567890")
	val := []byte(`{"id":"order-12345","status":"created","amount":199.95,"currency":"USD"}`)
	cas := uint64(time.Now().UnixNano())

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		obs.Mutation(gocbcore.DcpMutation{
			SeqNo:        uint64(i + 1),
			RevNo:        1,
			Cas:          cas,
			Datatype:     uint8(memd.DatatypeFlagJSON),
			VbID:         300,
			CollectionID: 0,
			Key:          key,
			Value:        val,
		})
		if len(consumer.tokens) == 64 {
			for j := range consumer.tokens {
				consumer.ack.Ack(&consumer.tokens[j])
			}
			consumer.tokens = consumer.tokens[:0]
		}
	}
	for j := range consumer.tokens {
		consumer.ack.Ack(&consumer.tokens[j])
	}
	consumer.tokens = consumer.tokens[:0]
	b.StopTimer()
}
