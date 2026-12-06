package kubernetes

import (
	"errors"
	"os"
	"strconv"
	"strings"

	"github.com/Trendyol/go-dcp/config"

	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/membership"
)

type statefulSetMembership struct {
	info *membership.Model
}

func (s *statefulSetMembership) GetInfo() *membership.Model {
	return s.info
}

func (s *statefulSetMembership) Close() {
}

var hostnameFunc = os.Hostname

func getPodOrdinalFromHostname() (int, error) {
	hostname := os.Getenv("POD_NAME")
	if hostname == "" {
		var err error
		hostname, err = hostnameFunc()
		if err != nil {
			return -1, err
		}
	}

	separatorIndex := strings.LastIndex(hostname, "-")

	if separatorIndex <= 0 || separatorIndex == len(hostname)-1 {
		return -1, errors.New("hostname is not in statefulSet format")
	}

	suffix := hostname[separatorIndex+1:]
	for i := range len(suffix) {
		if suffix[i] < '0' || suffix[i] > '9' {
			return -1, errors.New("hostname ordinal is not a non-negative integer")
		}
	}

	podOrdinal, err := strconv.Atoi(suffix)
	if err != nil || podOrdinal < 0 {
		return -1, errors.New("hostname ordinal is out of range")
	}

	return podOrdinal, nil
}

func NewStatefulSetMembership(config *config.Dcp) membership.Membership {
	podOrdinal, err := getPodOrdinalFromHostname()
	if err != nil {
		logger.Log.Error("error while get pod ordinal from hostname", "error", err)
		panic(err)
	}

	totalMembers := config.Dcp.Group.Membership.TotalMembers
	if totalMembers < 1 || podOrdinal >= totalMembers {
		err := errors.New("memberNumber is greater than totalMembers")
		logger.Log.Error(
			"error while statefulSet membership",
			"podOrdinal", podOrdinal,
			"totalMembers", totalMembers,
			"error", err,
		)
		panic(err)
	}
	memberNumber := podOrdinal + 1

	return &statefulSetMembership{
		info: &membership.Model{
			MemberNumber: memberNumber,
			TotalMembers: config.Dcp.Group.Membership.TotalMembers,
		},
	}
}
