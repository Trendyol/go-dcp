package servicediscovery

import (
	"fmt"
	"math"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"google.golang.org/grpc"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	sessionServiceName = "servicediscovery.ServiceDiscovery"
	sessionMethodName  = "Session"
	sessionFullMethod  = "/" + sessionServiceName + "/" + sessionMethodName
)

type messageKind uint32

const (
	messageKindUnspecified       messageKind = 0
	messageKindPingRequest       messageKind = 1
	messageKindPingResponse      messageKind = 2
	messageKindRegisterRequest   messageKind = 3
	messageKindRegisterResponse  messageKind = 4
	messageKindRebalanceRequest  messageKind = 5
	messageKindRebalanceResponse messageKind = 6
	messageKindClose             messageKind = 7
	messageKindReleasedReport    messageKind = 8
	messageKindBarrierReady      messageKind = 9
)

func (k messageKind) isResponse() bool {
	switch k {
	case messageKindPingResponse, messageKindRegisterResponse, messageKindRebalanceResponse:
		return true
	case messageKindUnspecified, messageKindPingRequest, messageKindRegisterRequest,
		messageKindRebalanceRequest, messageKindClose, messageKindReleasedReport, messageKindBarrierReady:
		return false
	default:
		return false
	}
}

type sessionMessage struct {
	From               *models.Identity
	Identity           *models.Identity
	Error              string
	AssignmentStrategy string
	MemberIDs          []string
	RequestID          uint64
	Epoch              uint64
	Kind               messageKind
	MemberNumber       int32
	TotalMembers       int32
	OK                 bool
}

type serviceDiscoveryGRPCServer interface {
	Session(grpc.ServerStream) error
}

var sessionStreamDesc = grpc.StreamDesc{
	StreamName:    sessionMethodName,
	ServerStreams: true,
	ClientStreams: true,
}

func sessionStreamHandler(srv any, stream grpc.ServerStream) error {
	handler, ok := srv.(serviceDiscoveryGRPCServer)
	if !ok {
		return fmt.Errorf("servicediscovery: invalid grpc server type %T", srv)
	}
	return handler.Session(stream)
}

var serviceDiscoveryServiceDesc = grpc.ServiceDesc{
	ServiceName: sessionServiceName,
	HandlerType: (*serviceDiscoveryGRPCServer)(nil),
	Streams: []grpc.StreamDesc{
		{
			StreamName:    sessionMethodName,
			Handler:       sessionStreamHandler,
			ServerStreams: true,
			ClientStreams: true,
		},
	},
	Metadata: "servicediscovery/proto/service_discovery.proto",
}

type sessionCodec struct{}

func (sessionCodec) Name() string {
	return "proto"
}

func (sessionCodec) Marshal(v any) (mem.BufferSlice, error) {
	msg, ok := v.(*sessionMessage)
	if !ok {
		return nil, fmt.Errorf("servicediscovery codec: unexpected marshal type %T", v)
	}
	return mem.BufferSlice{mem.SliceBuffer(marshalSessionMessage(msg))}, nil
}

func (sessionCodec) Unmarshal(data mem.BufferSlice, v any) error {
	msg, ok := v.(*sessionMessage)
	if !ok {
		return fmt.Errorf("servicediscovery codec: unexpected unmarshal type %T", v)
	}
	buf := data.MaterializeToBuffer(mem.DefaultBufferPool())
	defer buf.Free()
	return unmarshalSessionMessage(buf.ReadOnlyData(), msg)
}

func appendIdentityProto(dst []byte, id *models.Identity) []byte {
	if id == nil {
		return dst
	}
	if id.IP != "" {
		dst = protowire.AppendTag(dst, 1, protowire.BytesType)
		dst = protowire.AppendString(dst, id.IP)
	}
	if id.Name != "" {
		dst = protowire.AppendTag(dst, 2, protowire.BytesType)
		dst = protowire.AppendString(dst, id.Name)
	}
	if id.ClusterJoinTime != 0 {
		dst = protowire.AppendTag(dst, 3, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(id.ClusterJoinTime))
	}
	return dst
}

func unmarshalIdentityProto(raw []byte) (*models.Identity, error) {
	id := &models.Identity{}
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		raw = raw[n:]

		switch num {
		case 1:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("identity field 1: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			id.IP = v
			raw = raw[m:]
		case 2:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("identity field 2: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			id.Name = v
			raw = raw[m:]
		case 3:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("identity field 3: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			id.ClusterJoinTime = int64(v)
			raw = raw[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
		}
	}
	return id, nil
}

func marshalSessionMessage(msg *sessionMessage) []byte {
	if msg == nil {
		return nil
	}
	var dst []byte
	if msg.RequestID != 0 {
		dst = protowire.AppendTag(dst, 1, protowire.VarintType)
		dst = protowire.AppendVarint(dst, msg.RequestID)
	}
	if msg.Kind != 0 {
		dst = protowire.AppendTag(dst, 2, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(msg.Kind))
	}
	if msg.From != nil {
		sub := appendIdentityProto(nil, msg.From)
		dst = protowire.AppendTag(dst, 3, protowire.BytesType)
		dst = protowire.AppendBytes(dst, sub)
	}
	if msg.Identity != nil {
		sub := appendIdentityProto(nil, msg.Identity)
		dst = protowire.AppendTag(dst, 4, protowire.BytesType)
		dst = protowire.AppendBytes(dst, sub)
	}
	if msg.MemberNumber != 0 {
		dst = protowire.AppendTag(dst, 5, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(msg.MemberNumber))
	}
	if msg.TotalMembers != 0 {
		dst = protowire.AppendTag(dst, 6, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(msg.TotalMembers))
	}
	if msg.OK {
		dst = protowire.AppendTag(dst, 7, protowire.VarintType)
		dst = protowire.AppendVarint(dst, 1)
	}
	if msg.Error != "" {
		dst = protowire.AppendTag(dst, 8, protowire.BytesType)
		dst = protowire.AppendString(dst, msg.Error)
	}
	for _, id := range msg.MemberIDs {
		dst = protowire.AppendTag(dst, 9, protowire.BytesType)
		dst = protowire.AppendString(dst, id)
	}
	if msg.Epoch != 0 {
		dst = protowire.AppendTag(dst, 10, protowire.VarintType)
		dst = protowire.AppendVarint(dst, msg.Epoch)
	}
	if msg.AssignmentStrategy != "" {
		dst = protowire.AppendTag(dst, 11, protowire.BytesType)
		dst = protowire.AppendString(dst, msg.AssignmentStrategy)
	}
	return dst
}

func consumeSessionVarint(num protowire.Number, raw []byte, msg *sessionMessage) (int, error) {
	v, m := protowire.ConsumeVarint(raw)
	if m < 0 {
		return 0, protowire.ParseError(m)
	}
	switch num {
	case 1:
		msg.RequestID = v
	case 2:
		if v > math.MaxUint32 {
			return 0, fmt.Errorf("session field 2: value %d overflows uint32", v)
		}
		msg.Kind = messageKind(v)
	case 5:
		i64 := int64(v)
		if i64 < math.MinInt32 || i64 > math.MaxInt32 {
			return 0, fmt.Errorf("session field 5: value %d overflows int32", v)
		}
		msg.MemberNumber = int32(i64)
	case 6:
		i64 := int64(v)
		if i64 < math.MinInt32 || i64 > math.MaxInt32 {
			return 0, fmt.Errorf("session field 6: value %d overflows int32", v)
		}
		msg.TotalMembers = int32(i64)
	case 7:
		msg.OK = v != 0
	case 10:
		msg.Epoch = v
	default:
	}
	return m, nil
}

func consumeSessionString(num protowire.Number, raw []byte, msg *sessionMessage) (int, error) {
	v, m := protowire.ConsumeString(raw)
	if m < 0 {
		return 0, protowire.ParseError(m)
	}
	switch num {
	case 8:
		msg.Error = v
	case 9:
		if len(msg.MemberIDs) >= config.MaxTotalMembers {
			return 0, fmt.Errorf("session field 9: member_ids count exceeds max %d", config.MaxTotalMembers)
		}
		msg.MemberIDs = append(msg.MemberIDs, v)
	case 11:
		msg.AssignmentStrategy = v
	default:
	}
	return m, nil
}

func consumeSessionField(num protowire.Number, typ protowire.Type, raw []byte, msg *sessionMessage) (int, error) {
	switch num {
	case 1, 2, 5, 6, 7, 10:
		if typ != protowire.VarintType {
			return 0, fmt.Errorf("session field %d: unexpected wire type %d", num, typ)
		}
		return consumeSessionVarint(num, raw, msg)
	case 3, 4:
		if typ != protowire.BytesType {
			return 0, fmt.Errorf("session field %d: unexpected wire type %d", num, typ)
		}
		sub, m := protowire.ConsumeBytes(raw)
		if m < 0 {
			return 0, protowire.ParseError(m)
		}
		id, err := unmarshalIdentityProto(sub)
		if err != nil {
			return 0, err
		}
		if num == 3 {
			msg.From = id
		} else {
			msg.Identity = id
		}
		return m, nil
	case 8, 9, 11:
		if typ != protowire.BytesType {
			return 0, fmt.Errorf("session field %d: unexpected wire type %d", num, typ)
		}
		return consumeSessionString(num, raw, msg)
	default:
		m := protowire.ConsumeFieldValue(num, typ, raw)
		if m < 0 {
			return 0, protowire.ParseError(m)
		}
		return m, nil
	}
}

func unmarshalSessionMessage(raw []byte, msg *sessionMessage) error {
	*msg = sessionMessage{}
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return protowire.ParseError(n)
		}
		raw = raw[n:]
		m, err := consumeSessionField(num, typ, raw, msg)
		if err != nil {
			return err
		}
		raw = raw[m:]
	}
	return nil
}
