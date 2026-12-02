package membership

import (
	"context"
	"slices"

	"github.com/Trendyol/go-dcp/logger"
	"github.com/cespare/xxhash/v2"
)

type Membership interface {
	GetInfo() *Model
	Close()
}

// RebalanceCoordinator is an optional interface implemented by membership
// providers (such as Couchbase and Kubernetes HA) that support a two-phase
// release-before-acquire rebalance barrier across group members.
type RebalanceCoordinator interface {
	MarkReleased(ctx context.Context, epoch uint64) error
	WaitAllReleased(ctx context.Context, epoch uint64) bool
}

const (
	StaticMembershipType                = "static"
	CouchbaseMembershipType             = "couchbase"
	KubernetesStatefulSetMembershipType = "kubernetesStatefulSet"
	KubernetesHaMembershipType          = "kubernetesHa"
	DynamicMembershipType               = "dynamic"
)

type Model struct {
	MemberID           string
	AssignmentStrategy string
	MemberIDs          []string
	Epoch              uint64
	MemberNumber       int
	TotalMembers       int
	ForceFullRebalance bool
}

// ComputeTopologyEpoch computes a deterministic non-zero 64-bit epoch from the
// effective assignment strategy and the sorted list of active member IDs.
func ComputeTopologyEpoch(strategy string, sortedMemberIDs []string) uint64 {
	if len(sortedMemberIDs) == 0 {
		return 0
	}
	h := xxhash.New()
	_, _ = h.WriteString(strategy)
	for _, id := range sortedMemberIDs {
		_, _ = h.WriteString("\x00")
		_, _ = h.WriteString(id)
	}
	sum := h.Sum64()
	if sum == 0 {
		return 1
	}
	return sum
}

// HasDepartedMember reports whether any member ID present in prevSorted is
// absent from nextSorted. Both slices must be sorted in ascending order.
func HasDepartedMember(prevSorted, nextSorted []string) bool {
	if len(prevSorted) == 0 {
		return false
	}
	for _, id := range prevSorted {
		if _, found := slices.BinarySearch(nextSorted, id); !found {
			return true
		}
	}
	return false
}

func (s *Model) IsChanged(other *Model) bool {
	if other == nil {
		return true
	}

	res := s.ForceFullRebalance ||
		s.MemberNumber != other.MemberNumber ||
		s.TotalMembers != other.TotalMembers ||
		s.MemberID != other.MemberID ||
		s.AssignmentStrategy != other.AssignmentStrategy ||
		!slices.Equal(s.MemberIDs, other.MemberIDs) ||
		(s.Epoch != 0 && other.Epoch != 0 && s.Epoch != other.Epoch)
	if !res {
		logger.Log.Info("membership info not changed")
	}

	return res
}
