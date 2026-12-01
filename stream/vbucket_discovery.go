package stream

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/kubernetes"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
	"github.com/asaskevich/EventBus"
)

type VBucketDiscovery interface {
	Get() []uint16
	Close()
	GetMetric() *VBucketDiscoveryMetric
}

type vBucketDiscovery struct {
	membership             membership.Membership
	vBucketDiscoveryMetric *VBucketDiscoveryMetric
	lastAppliedInfo        *membership.Model
	assignmentStrategy     string
	vBucketNumber          int
	mu                     sync.RWMutex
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

type VBucketDiscoveryMetric struct {
	Type                 string
	TotalMembers         int
	MemberNumber         int
	VBucketCount         int
	AssignedVBucketCount int
	VBucketRangeStart    uint16
	VBucketRangeEnd      uint16
}

func (s *vBucketDiscovery) Get() []uint16 {
	receivedInfo := s.membership.GetInfo()
	if receivedInfo == nil || receivedInfo.TotalMembers < 1 || receivedInfo.TotalMembers > config.MaxTotalMembers ||
		receivedInfo.MemberNumber < 1 || receivedInfo.MemberNumber > receivedInfo.TotalMembers {
		err := fmt.Errorf("invalid membership info received: %+v", receivedInfo)
		logger.Log.Error("error while discovering vbuckets", "error", err)
		return nil
	}

	var readyToStreamVBuckets []uint16
	if receivedInfo.TotalMembers > s.vBucketNumber {
		// Avoid allocating TotalMembers chunks when members exceed vBucket count.
		if receivedInfo.MemberNumber <= s.vBucketNumber {
			readyToStreamVBuckets = []uint16{uint16(receivedInfo.MemberNumber - 1)}
		} else {
			readyToStreamVBuckets = []uint16{}
		}
	} else if s.assignmentStrategy == config.VBucketAssignmentConsistent {
		readyToStreamVBuckets = assignVBucketsConsistent(s.vBucketNumber, receivedInfo.MemberNumber, receivedInfo.TotalMembers)
	} else {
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
		"memberNumber", receivedInfo.MemberNumber,
		"totalMembers", receivedInfo.TotalMembers,
		"count", len(readyToStreamVBuckets),
		"start", start,
		"end", end,
	)

	s.mu.Lock()
	s.lastAppliedInfo = &membership.Model{
		MemberNumber: receivedInfo.MemberNumber,
		TotalMembers: receivedInfo.TotalMembers,
	}
	s.vBucketDiscoveryMetric.TotalMembers = receivedInfo.TotalMembers
	s.vBucketDiscoveryMetric.MemberNumber = receivedInfo.MemberNumber
	s.vBucketDiscoveryMetric.AssignedVBucketCount = len(readyToStreamVBuckets)
	s.vBucketDiscoveryMetric.VBucketRangeStart = start
	s.vBucketDiscoveryMetric.VBucketRangeEnd = end
	s.mu.Unlock()

	return readyToStreamVBuckets
}

// HasPendingMembershipChange reports whether membership changed after the last Get() call.
func (s *vBucketDiscovery) HasPendingMembershipChange() bool {
	s.mu.RLock()
	last := s.lastAppliedInfo
	s.mu.RUnlock()
	if last == nil {
		return false
	}
	current := s.membership.GetInfo()
	if current == nil {
		return false
	}
	return current.IsChanged(last)
}

func (s *vBucketDiscovery) Close() {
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

	strategy := strings.TrimSpace(cfg.Dcp.Group.Membership.AssignmentStrategy)
	if strategy == "" {
		strategy = config.VBucketAssignmentRange
	}

	return &vBucketDiscovery{
		vBucketNumber:      vBucketNumber,
		membership:         ms,
		assignmentStrategy: strategy,
		vBucketDiscoveryMetric: &VBucketDiscoveryMetric{
			VBucketCount: vBucketNumber,
			Type:         cfg.Dcp.Group.Membership.Type,
		},
	}
}
