package stream

import (
	"errors"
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
	vBucketNumber          int
	mu                     sync.RWMutex
}

type VBucketDiscoveryMetric struct {
	Type              string
	TotalMembers      int
	MemberNumber      int
	VBucketCount      int
	VBucketRangeStart uint16
	VBucketRangeEnd   uint16
}

func (s *vBucketDiscovery) Get() []uint16 {
	vBuckets := make([]uint16, 0, s.vBucketNumber)

	for i := 0; i < s.vBucketNumber; i++ {
		vBuckets = append(vBuckets, uint16(i))
	}

	receivedInfo := s.membership.GetInfo()

	readyToStreamVBuckets := helpers.ChunkSlice[uint16](vBuckets, receivedInfo.TotalMembers)[receivedInfo.MemberNumber-1]

	start := readyToStreamVBuckets[0]
	end := readyToStreamVBuckets[len(readyToStreamVBuckets)-1]

	logger.Log.Info(
		"vbucket range assigned",
		"memberNumber", receivedInfo.MemberNumber,
		"totalMembers", receivedInfo.TotalMembers,
		"start", start,
		"end", end,
	)

	s.mu.Lock()
	s.vBucketDiscoveryMetric.TotalMembers = receivedInfo.TotalMembers
	s.vBucketDiscoveryMetric.MemberNumber = receivedInfo.MemberNumber
	s.vBucketDiscoveryMetric.VBucketRangeStart = start
	s.vBucketDiscoveryMetric.VBucketRangeEnd = end
	s.mu.Unlock()

	return readyToStreamVBuckets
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

func NewVBucketDiscovery(client couchbase.Client,
	config *config.Dcp,
	vBucketNumber int,
	bus EventBus.Bus,
) VBucketDiscovery {
	var ms membership.Membership

	switch config.Dcp.Group.Membership.Type {
	case membership.StaticMembershipType:
		ms = membership.NewStaticMembership(config)
	case membership.CouchbaseMembershipType:
		ms = couchbase.NewCBMembership(config, client, bus)
	case membership.KubernetesStatefulSetMembershipType:
		ms = kubernetes.NewStatefulSetMembership(config)
	case membership.KubernetesHaMembershipType:
		ms = kubernetes.NewHaMembership(config, bus)
	case membership.DynamicMembershipType:
		ms = membership.NewDynamicMembership(bus)
	case membership.LilCouchbaseMembershipType:
		ms = couchbase.NewLilCBMembership(config, client, bus)
	default:
		err := errors.New("unknown membership")
		logger.Log.Error("error while try to use membership", "type", config.Dcp.Group.Membership.Type, "error", err)
		panic(err)
	}

	logger.Log.Debug("vbucket discovery opened", "membershipType", config.Dcp.Group.Membership.Type)

	return &vBucketDiscovery{
		vBucketNumber: vBucketNumber,
		membership:    ms,
		vBucketDiscoveryMetric: &VBucketDiscoveryMetric{
			VBucketCount: vBucketNumber,
			Type:         config.Dcp.Group.Membership.Type,
		},
	}
}
