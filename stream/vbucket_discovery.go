package stream

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/kubernetes"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/asaskevich/EventBus"
	"github.com/cespare/xxhash/v2"
)

type VBucketDiscovery interface {
	Get() []uint16
	Close()
	GetMetric() *VBucketDiscoveryMetric
}

type vBucketDiscovery struct {
	membership             membership.Membership
	coordinator            membership.RebalanceCoordinator
	vBucketDiscoveryMetric *VBucketDiscoveryMetric
	lastAppliedInfo        *membership.Model
	lastAppliedRaw         *membership.Model
	closedCh               chan struct{}
	assignmentStrategy     string
	vBucketNumber          int
	mu                     sync.RWMutex
	closeOnce              sync.Once
}

// jumpConsistentHash assigns a deterministic bucket in [0, numBuckets) using
// Lamping & Veach's jump consistent hash. Scaling N -> N+1 moves only ~1/(N+1)
// of keys and never moves keys between existing buckets 0..N-1.
func jumpConsistentHash(key uint64, numBuckets int) int {
	var b int64 = -1
	var j int64
	for j < int64(numBuckets) {
		b = j
		key = key*2862933555777941757 + 1
		j = int64(float64(b+1) * (float64(int64(1)<<31) / float64((key>>33)+1)))
	}
	return int(b)
}

func assignVBucketsConsistent(vBucketNumber, memberNumber, totalMembers int) []uint16 {
	targetBucket := memberNumber - 1
	assigned := make([]uint16, 0, vBucketNumber/totalMembers+1)
	for vb := range vBucketNumber {
		if jumpConsistentHash(uint64(vb), totalMembers) == targetBucket {
			assigned = append(assigned, uint16(vb))
		}
	}
	return assigned
}

func hrwScore(memberID string, vbID uint16, buf []byte) uint64 {
	buf = append(buf[:0], memberID...)
	buf = append(buf, 0)
	buf = binary.BigEndian.AppendUint16(buf, vbID)
	return xxhash.Sum64(buf)
}

// assignVBucketsHRW assigns vBuckets using Highest Random Weight (Rendezvous)
// hashing keyed by stable member IDs. Removing or adding any member moves only
// that member's ~1/N share; surviving members keep 100% of their open vBuckets.
func assignVBucketsHRW(vBucketNumber int, selfID string, memberIDs []string) []uint16 {
	if len(memberIDs) == 0 || selfID == "" {
		return nil
	}
	sortedIDs := slices.Clone(memberIDs)
	slices.Sort(sortedIDs)

	assigned := make([]uint16, 0, vBucketNumber/len(sortedIDs)+1)
	var scratch [128]byte
	for vb := range vBucketNumber {
		vbID := uint16(vb)
		bestID := sortedIDs[0]
		bestScore := hrwScore(bestID, vbID, scratch[:0])
		for _, id := range sortedIDs[1:] {
			score := hrwScore(id, vbID, scratch[:0])
			if score > bestScore {
				bestScore = score
				bestID = id
			}
		}
		if bestID == selfID {
			assigned = append(assigned, vbID)
		}
	}
	return assigned
}

type VBucketDiscoveryMetric struct {
	Type                 string
	AssignmentStrategy   string
	TotalMembers         int
	MemberNumber         int
	VBucketCount         int
	AssignedVBucketCount int
	VBucketRangeStart    uint16
	VBucketRangeEnd      uint16
}

func (s *vBucketDiscovery) Get() []uint16 {
	select {
	case <-s.closedCh:
		return nil
	default:
	}

	receivedInfo := s.membership.GetInfo()
	if receivedInfo == nil || receivedInfo.TotalMembers < 1 || receivedInfo.TotalMembers > config.MaxTotalMembers ||
		receivedInfo.MemberNumber < 1 || receivedInfo.MemberNumber > receivedInfo.TotalMembers {
		err := fmt.Errorf("invalid membership info received: %+v", receivedInfo)
		logger.Log.Error("error while discovering vbuckets", "error", err)
		return nil
	}

	effectiveStrategy := s.assignmentStrategy
	if receivedInfo.AssignmentStrategy != "" {
		effectiveStrategy = receivedInfo.AssignmentStrategy
	}

	var readyToStreamVBuckets []uint16
	switch {
	case effectiveStrategy == config.VBucketAssignmentConsistent && len(receivedInfo.MemberIDs) > 0 && receivedInfo.MemberID != "":
		readyToStreamVBuckets = assignVBucketsHRW(s.vBucketNumber, receivedInfo.MemberID, receivedInfo.MemberIDs)
	case receivedInfo.TotalMembers > s.vBucketNumber:
		// Avoid allocating TotalMembers chunks when members exceed vBucket count.
		if receivedInfo.MemberNumber <= s.vBucketNumber {
			readyToStreamVBuckets = []uint16{uint16(receivedInfo.MemberNumber - 1)}
		} else {
			readyToStreamVBuckets = []uint16{}
		}
	case effectiveStrategy == config.VBucketAssignmentConsistent:
		readyToStreamVBuckets = assignVBucketsConsistent(s.vBucketNumber, receivedInfo.MemberNumber, receivedInfo.TotalMembers)
	default:
		vBuckets := make([]uint16, s.vBucketNumber)
		for i := range s.vBucketNumber {
			vBuckets[i] = uint16(i)
		}
		chunks := helpers.ChunkSlice[uint16](vBuckets, receivedInfo.TotalMembers)
		if len(chunks) < receivedInfo.MemberNumber {
			return nil
		}
		readyToStreamVBuckets = chunks[receivedInfo.MemberNumber-1]
	}

	var start, end uint16
	if len(readyToStreamVBuckets) > 0 {
		start = readyToStreamVBuckets[0]
		end = readyToStreamVBuckets[len(readyToStreamVBuckets)-1]
	}

	logger.Log.Info(
		"vbucket range assigned",
		"strategy", effectiveStrategy,
		"memberNumber", receivedInfo.MemberNumber,
		"totalMembers", receivedInfo.TotalMembers,
		"count", len(readyToStreamVBuckets),
		"start", start,
		"end", end,
	)

	s.mu.Lock()
	s.lastAppliedInfo = s.normalizeModel(receivedInfo)
	s.lastAppliedRaw = receivedInfo
	s.vBucketDiscoveryMetric.AssignmentStrategy = effectiveStrategy
	s.vBucketDiscoveryMetric.TotalMembers = receivedInfo.TotalMembers
	s.vBucketDiscoveryMetric.MemberNumber = receivedInfo.MemberNumber
	s.vBucketDiscoveryMetric.AssignedVBucketCount = len(readyToStreamVBuckets)
	s.vBucketDiscoveryMetric.VBucketRangeStart = start
	s.vBucketDiscoveryMetric.VBucketRangeEnd = end
	s.mu.Unlock()

	return readyToStreamVBuckets
}

func (s *vBucketDiscovery) normalizeModel(m *membership.Model) *membership.Model {
	if m == nil {
		return nil
	}
	effectiveStrategy := s.assignmentStrategy
	if m.AssignmentStrategy != "" {
		effectiveStrategy = m.AssignmentStrategy
	}
	return &membership.Model{
		MemberNumber:       m.MemberNumber,
		TotalMembers:       m.TotalMembers,
		MemberID:           m.MemberID,
		MemberIDs:          slices.Clone(m.MemberIDs),
		Epoch:              m.Epoch,
		AssignmentStrategy: effectiveStrategy,
	}
}

func (s *vBucketDiscovery) CurrentEpoch() uint64 {
	if current := s.membership.GetInfo(); current != nil {
		return current.Epoch
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lastAppliedInfo != nil {
		return s.lastAppliedInfo.Epoch
	}
	return 0
}

// AppliedEpoch returns the membership epoch of the most recent Get() assignment,
// avoiding publishing MarkReleased for a newer topology that arrived mid-release.
func (s *vBucketDiscovery) AppliedEpoch() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lastAppliedInfo != nil {
		return s.lastAppliedInfo.Epoch
	}
	return 0
}

// AppliedTotalMembers returns the TotalMembers count from the most recent Get() assignment.
func (s *vBucketDiscovery) AppliedTotalMembers() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lastAppliedInfo != nil {
		return s.lastAppliedInfo.TotalMembers
	}
	return 0
}

func (s *vBucketDiscovery) SetRebalanceCoordinator(coord membership.RebalanceCoordinator) {
	s.mu.Lock()
	s.coordinator = coord
	s.mu.Unlock()
}

func (s *vBucketDiscovery) RebalanceCoordinator() membership.RebalanceCoordinator {
	s.mu.RLock()
	coord := s.coordinator
	s.mu.RUnlock()
	if coord != nil {
		return coord
	}
	if mCoord, ok := s.membership.(membership.RebalanceCoordinator); ok {
		return mCoord
	}
	return nil
}

// PendingMembershipChange reports whether membership changed after the last Get() call
// and whether the pending model requires a forced full rebalance.
func (s *vBucketDiscovery) PendingMembershipChange() (changed bool, forceFull bool) {
	s.mu.RLock()
	last := s.lastAppliedInfo
	lastRaw := s.lastAppliedRaw
	s.mu.RUnlock()
	if last == nil {
		return false, false
	}
	raw := s.membership.GetInfo()
	if raw == nil {
		return false, false
	}
	if raw != lastRaw && raw.ForceFullRebalance {
		return true, true
	}
	current := s.normalizeModel(raw)
	return current.IsChanged(last), false
}

// HasPendingMembershipChange reports whether membership changed after the last Get() call.
func (s *vBucketDiscovery) HasPendingMembershipChange() bool {
	changed, _ := s.PendingMembershipChange()
	return changed
}

func (s *vBucketDiscovery) Closed() <-chan struct{} {
	return s.closedCh
}

// CancelWait unblocks any barrier/open waits without deregistering from membership.
func (s *vBucketDiscovery) CancelWait() {
	s.closeOnce.Do(func() {
		if s.closedCh != nil {
			close(s.closedCh)
		}
	})
}

// HasAppliedAssignment reports whether Get() has already received an assignment.
func (s *vBucketDiscovery) HasAppliedAssignment() bool {
	s.mu.RLock()
	applied := s.lastAppliedInfo != nil
	s.mu.RUnlock()
	return applied
}

func (s *vBucketDiscovery) Close() {
	s.CancelWait()
	s.membership.Close()
	logger.Log.Debug("vbucket discovery closed")
}

func (s *vBucketDiscovery) GetMetric() *VBucketDiscoveryMetric {
	s.mu.RLock()
	m := *s.vBucketDiscoveryMetric
	s.mu.RUnlock()
	return &m
}

func (s *vBucketDiscovery) GetMembershipMetric() *couchbase.MembershipMetric {
	if provider, ok := s.membership.(couchbase.MembershipMetricProvider); ok {
		return provider.GetMetric()
	}
	return nil
}

func NewVBucketDiscovery(client couchbase.Client,
	cfg *config.Dcp,
	vBucketNumber int,
	bus EventBus.Bus,
) VBucketDiscovery {
	var ms membership.Membership

	switch cfg.Dcp.Group.Membership.Type {
	case membership.StaticMembershipType:
		ms = membership.NewStaticMembership(cfg)
	case membership.CouchbaseMembershipType:
		ms = couchbase.NewCBMembership(cfg, client, bus)
	case membership.KubernetesStatefulSetMembershipType:
		ms = kubernetes.NewStatefulSetMembership(cfg)
	case membership.KubernetesHaMembershipType:
		ms = kubernetes.NewHaMembership(cfg, bus)
	case membership.DynamicMembershipType:
		ms = membership.NewDynamicMembership(bus)
	default:
		err := errors.New("unknown membership")
		logger.Log.Error("error while try to use membership", "type", cfg.Dcp.Group.Membership.Type, "error", err)
		panic(err)
	}

	logger.Log.Debug("vbucket discovery opened", "membershipType", cfg.Dcp.Group.Membership.Type)

	strategy := cfg.EffectiveAssignmentStrategy()

	return &vBucketDiscovery{
		vBucketNumber:      vBucketNumber,
		membership:         ms,
		closedCh:           make(chan struct{}),
		assignmentStrategy: strategy,
		vBucketDiscoveryMetric: &VBucketDiscoveryMetric{
			VBucketCount:       vBucketNumber,
			Type:               cfg.Dcp.Group.Membership.Type,
			AssignmentStrategy: strategy,
		},
	}
}
