package couchbase

import (
	"context"
	"testing"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/wrapper"
	"github.com/couchbase/gocbcore/v10"
)

func BenchmarkRollbackMitigation_ObserveSweep64VB(b *testing.B) {
	const numVB = 64
	vbIDs := make([]uint16, numVB)
	persisted := wrapper.CreateConcurrentSwissMap[uint16, []*vbUUIDAndSeqNo](numVB)
	vbUUIDMap := wrapper.CreateConcurrentSwissMap[uint16, gocbcore.VbUUID](numVB)
	for i := range numVB {
		vbID := uint16(i)
		vbIDs[i] = vbID
		persisted.Store(vbID, []*vbUUIDAndSeqNo{
			{vbUUID: 100, seqNo: 10},
			{vbUUID: 100, seqNo: 10},
		})
		vbUUIDMap.Store(vbID, 100)
	}

	rm := NewRollbackMitigation(
		&mockClient{},
		&config.Dcp{},
		vbIDs,
		func(*models.PersistSeqNo) {},
	).(*rollbackMitigation)
	rm.SetPersistSeqNoValueDispatcher(func(uint16, gocbcore.VbUUID, gocbcore.SeqNo) {})
	rm.persistedSeqNos.Store(persisted)
	rm.vbUUIDMap.Store(vbUUIDMap)
	rm.activeGroupID.Store(1)

	res := &gocbcore.ObserveVbResult{
		VbUUID:       100,
		PersistSeqNo: 20,
	}
	rm.observeVbFn = func(_ uint16, _ int, _ gocbcore.VbUUID, cb func(*gocbcore.ObserveVbResult, error)) {
		cb(res, nil)
	}

	ctx := context.Background()
	stopCh := make(chan struct{})

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		rm.runObserveSweep(ctx, 1, stopCh)
	}
}
