package models

import (
	"errors"

	"github.com/Trendyol/go-dcp/logger"
	"github.com/bytedance/sonic"
)

type Identity struct {
	IP              string
	Name            string
	ClusterJoinTime int64
}

func (k *Identity) String() string {
	str, err := sonic.Marshal(k)
	if err != nil {
		logger.Log.Error("error while marshalling identity", "error", err)
		panic(err)
	}

	return string(str)
}

func (k *Identity) Equal(other *Identity) bool {
	if k == nil || other == nil {
		return k == other
	}
	return k.IP == other.IP && k.Name == other.Name
}

func ParseIdentityFromStr(str string) (*Identity, error) {
	if str == "" {
		return nil, errors.New("empty identity string")
	}

	var identity Identity
	err := sonic.Unmarshal([]byte(str), &identity)
	if err != nil {
		return nil, err
	}
	if identity.IP == "" || identity.Name == "" {
		return nil, errors.New("identity IP and Name are required")
	}

	return &identity, nil
}

func NewIdentityFromStr(str string) *Identity {
	identity, err := ParseIdentityFromStr(str)
	if err != nil {
		logger.Log.Error("error while unmarshalling identity", "error", err)
		panic(err)
	}

	return identity
}
