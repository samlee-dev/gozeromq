package security

import (
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// MechanismStatus is the handshake status of a security mechanism.
type MechanismStatus int

const (
	MechanismHandshaking MechanismStatus = iota
	MechanismReady
	MechanismError
)

// IMechanism holds the methods that a concrete security mechanism provides.
type IMechanism interface {
	//  Releases the resources of the mechanism.
	Delete()

	//  Prepare next handshake command that is to be sent to the peer.
	NextHandshakeCommand(msg *core.Msg) error

	//  Process the handshake command received from the peer.
	ProcessHandshakeCommand(msg *core.Msg) error

	Encode(msg *core.Msg) error

	Decode(msg *core.Msg) error

	//  Notifies mechanism about availability of ZAP message.
	ZapMsgAvailable() error

	//  Returns the status of this mechanism.
	Status() MechanismStatus

	//  This is called by ParseMetadata whenever it
	//  parses a new property. The function should return nil
	//  on success and an error otherwise. Signaling error
	//  prevents parser from
	//  parsing remaining data.
	//  Concrete mechanisms override this
	//  method to handle custom processing.
	Property(name string, value []byte) error
}

// Mechanism is the state common to all security mechanisms; concrete
// mechanisms embed it.
type Mechanism struct {
	//  The most derived object; virtual methods are called through it.
	VMechanism IMechanism

	Options core.Options

	//  Properties received from ZMTP peer.
	zmtpProperties base.MetadataDict

	//  Properties received from ZAP server.
	zapProperties base.MetadataDict

	routingId base.Blob

	userId base.Blob
}

// SetVirtualMechanism records the most derived object.
func (m *Mechanism) SetVirtualMechanism(v IMechanism) {
	m.VMechanism = v
}

func (m *Mechanism) CtorMechanism(options *core.Options) {
	m.Options = options.Copy()
	m.zmtpProperties = make(base.MetadataDict)
	m.zapProperties = make(base.MetadataDict)
}

func (m *Mechanism) Delete() {
}

func (m *Mechanism) Encode(msg *core.Msg) error {
	return nil
}

func (m *Mechanism) Decode(msg *core.Msg) error {
	return nil
}

// ZapMsgAvailable notifies mechanism about availability of ZAP message.
func (m *Mechanism) ZapMsgAvailable() error {
	return nil
}

func (m *Mechanism) ZmtpProperties() base.MetadataDict {
	return m.zmtpProperties
}

func (m *Mechanism) ZapProperties() base.MetadataDict {
	return m.zapProperties
}

func (m *Mechanism) SetPeerRoutingId(idPtr []byte) {
	m.routingId.Set(idPtr)
}

func (m *Mechanism) PeerRoutingId(msg *core.Msg) {
	base.NoError(msg.InitSize(m.routingId.Size()))
	copy(msg.Data(), m.routingId.Data()[:m.routingId.Size()])
	msg.SetFlags(core.MsgRoutingId)
}

func (m *Mechanism) SetUserId(userId []byte) {
	m.userId.Set(userId)
	//  An existing value is not overwritten.
	if _, ok := m.zapProperties[base.ZMQ_MSG_PROPERTY_USER_ID]; !ok {
		m.zapProperties[base.ZMQ_MSG_PROPERTY_USER_ID] = string(userId)
	}
}

func (m *Mechanism) UserId() *base.Blob {
	return &m.userId
}

const (
	socketTypePair    = "PAIR"
	socketTypePub     = "PUB"
	socketTypeSub     = "SUB"
	socketTypeReq     = "REQ"
	socketTypeRep     = "REP"
	socketTypeDealer  = "DEALER"
	socketTypeRouter  = "ROUTER"
	socketTypePull    = "PULL"
	socketTypePush    = "PUSH"
	socketTypeXpub    = "XPUB"
	socketTypeXsub    = "XSUB"
	socketTypeStream  = "STREAM"
	socketTypeServer  = "SERVER"
	socketTypeClient  = "CLIENT"
	socketTypeRadio   = "RADIO"
	socketTypeDish    = "DISH"
	socketTypeGather  = "GATHER"
	socketTypeScatter = "SCATTER"
	socketTypeDgram   = "DGRAM"
	socketTypePeer    = "PEER"
	socketTypeChannel = "CHANNEL"
)

// MechanismSocketTypeString returns the name of a socket type.
//
// Only used to identify the socket for the Socket-Type
// property in the wire protocol.
func MechanismSocketTypeString(socketType int) string {
	// TODO the order must of the names must correspond to the values resp. order of ZMQ_* socket type definitions in zmq.h!
	names := [...]string{socketTypePair, socketTypePub,
		socketTypeSub, socketTypeReq,
		socketTypeRep, socketTypeDealer,
		socketTypeRouter, socketTypePull,
		socketTypePush, socketTypeXpub,
		socketTypeXsub, socketTypeStream,
		socketTypeServer, socketTypeClient,
		socketTypeRadio, socketTypeDish,
		socketTypeGather, socketTypeScatter,
		socketTypeDgram, socketTypePeer,
		socketTypeChannel,
	}
	namesCount := len(names)
	base.ZmqAssert(socketType >= 0 &&
		socketType < namesCount)
	return names[socketType]
}

const (
	mechanismNameLenSize  = 1
	mechanismValueLenSize = 4
)

// mechanismPropertyLen returns the encoded length of a property whose name
// and value have the given lengths.
func mechanismPropertyLen(nameLen int, valueLen int) int {
	return mechanismNameLenSize + nameLen + mechanismValueLenSize + valueLen
}

// mechanismStrlen returns the length of s up to the first zero byte, if any.
func mechanismStrlen(s string) int {
	n := strings.IndexByte(s, 0)
	if n < 0 {
		n = len(s)
	}
	return n
}

// mechanismNameLen returns the length of a property name, which must fit in
// one byte.
func mechanismNameLen(name string) int {
	nameLen := mechanismStrlen(name)
	base.ZmqAssert(nameLen <= math.MaxUint8)
	return nameLen
}

// MechanismAddProperty encodes a property into ptr and returns the number of
// bytes written.
func MechanismAddProperty(ptr []byte, name string, value []byte) int {
	nameLen := mechanismNameLen(name)
	totalLen := mechanismPropertyLen(nameLen, len(value))
	base.ZmqAssert(totalLen <= len(ptr))

	ptr[0] = uint8(nameLen)
	ptr = ptr[mechanismNameLenSize:]
	copy(ptr, name[:nameLen])
	ptr = ptr[nameLen:]
	base.ZmqAssert(len(value) <= 0x7FFFFFFF)
	base.PutUint32(ptr, uint32(len(value)))
	ptr = ptr[mechanismValueLenSize:]
	copy(ptr, value)

	return totalLen
}

// MechanismPropertyLen returns the encoded length of a property with the
// given name and value length.
func MechanismPropertyLen(name string, valueLen int) int {
	return mechanismPropertyLen(mechanismNameLen(name), valueLen)
}

const (
	ZMTP_PROPERTY_SOCKET_TYPE = "Socket-Type"
	ZMTP_PROPERTY_IDENTITY    = "Identity"
)

// AddBasicProperties encodes the basic properties into ptr and returns the
// number of bytes written.
func (m *Mechanism) AddBasicProperties(ptr []byte) int {
	pos := 0

	//  Add socket type property
	socketType := MechanismSocketTypeString(int(m.Options.Type))
	pos += MechanismAddProperty(ptr[pos:], ZMTP_PROPERTY_SOCKET_TYPE,
		[]byte(socketType))

	//  Add identity (aka routing id) property
	if m.Options.Type == base.ZMQ_REQ || m.Options.Type == base.ZMQ_DEALER ||
		m.Options.Type == base.ZMQ_ROUTER {
		pos += MechanismAddProperty(ptr[pos:],
			ZMTP_PROPERTY_IDENTITY,
			m.Options.RoutingId[:m.Options.RoutingIdSize])
	}

	//  Iterate in the order of the keys.
	for _, first := range slices.Sorted(maps.Keys(m.Options.AppMetadata)) {
		second := m.Options.AppMetadata[first]
		pos +=
			MechanismAddProperty(ptr[pos:], first,
				[]byte(second[:mechanismStrlen(second)]))
	}

	return pos
}

func (m *Mechanism) BasicPropertiesLen() int {
	socketType := MechanismSocketTypeString(int(m.Options.Type))
	metaLen := 0

	//  Iterate in the order of the keys.
	for _, first := range slices.Sorted(maps.Keys(m.Options.AppMetadata)) {
		second := m.Options.AppMetadata[first]
		metaLen +=
			MechanismPropertyLen(first, mechanismStrlen(second))
	}

	identityLen := 0
	if m.Options.Type == base.ZMQ_REQ || m.Options.Type == base.ZMQ_DEALER ||
		m.Options.Type == base.ZMQ_ROUTER {
		identityLen = MechanismPropertyLen(ZMTP_PROPERTY_IDENTITY, int(m.Options.RoutingIdSize))
	}

	return MechanismPropertyLen(ZMTP_PROPERTY_SOCKET_TYPE, len(socketType)) +
		metaLen +
		identityLen
}

// MakeCommandWithBasicProperties initializes msg with prefix followed by the
// basic properties.
func (m *Mechanism) MakeCommandWithBasicProperties(msg *core.Msg, prefix string) {
	commandSize := len(prefix) + m.BasicPropertiesLen()
	base.NoError(msg.InitSize(commandSize))

	ptr := msg.Data()

	//  Add prefix
	copy(ptr, prefix)
	ptr = ptr[len(prefix):]

	m.AddBasicProperties(ptr)
}

// ParseMetadata parses a metadata.
// Metadata consists of a list of properties consisting of
// name and value as size-specified strings.
// Returns nil on success and an error otherwise.
func (m *Mechanism) ParseMetadata(ptr []byte, zapFlag bool) error {
	bytesLeft := len(ptr)

	for bytesLeft > 1 {
		nameLength := int(ptr[0])
		ptr = ptr[mechanismNameLenSize:]
		bytesLeft -= mechanismNameLenSize
		if bytesLeft < nameLength {
			break
		}

		name := string(ptr[:nameLength])
		ptr = ptr[nameLength:]
		bytesLeft -= nameLength
		if bytesLeft < mechanismValueLenSize {
			break
		}

		valueLength := int(base.GetUint32(ptr))
		ptr = ptr[mechanismValueLenSize:]
		bytesLeft -= mechanismValueLenSize
		if bytesLeft < valueLength {
			break
		}

		value := ptr[:valueLength]
		ptr = ptr[valueLength:]
		bytesLeft -= valueLength

		if name == ZMTP_PROPERTY_IDENTITY && m.Options.RecvRoutingId {
			m.SetPeerRoutingId(value)
		} else if name == ZMTP_PROPERTY_SOCKET_TYPE {
			if !m.CheckSocketType(value) {
				return base.EINVAL
			}
		} else {
			if err := m.VMechanism.Property(name, value); err != nil {
				return err
			}
		}
		properties := m.zmtpProperties
		if zapFlag {
			properties = m.zapProperties
		}
		//  An existing value is not overwritten.
		if _, ok := properties[name]; !ok {
			properties[name] = string(value)
		}
	}
	if bytesLeft > 0 {
		return base.EPROTO
	}
	return nil
}

// Property is called by ParseMetadata whenever it
// parses a new property. The function should return nil
// on success and an error otherwise. Signaling error
// prevents parser from
// parsing remaining data.
// Concrete mechanisms override this
// method to handle custom processing.
func (m *Mechanism) Property(name string, value []byte) error {
	//  Default implementation does not check
	//  property values and returns 0 to signal success.
	return nil
}

// mechanismStrequals reports whether actualType equals expectedType.
func mechanismStrequals(actualType []byte, expectedType string) bool {
	return len(actualType) == len(expectedType) &&
		string(actualType) == expectedType
}

// CheckSocketType returns true iff socket associated with the mechanism
// is compatible with a given socket type 'type_'.
func (m *Mechanism) CheckSocketType(type_ []byte) bool {
	switch m.Options.Type {
	case base.ZMQ_REQ:
		return mechanismStrequals(type_, socketTypeRep) ||
			mechanismStrequals(type_, socketTypeRouter)
	case base.ZMQ_REP:
		return mechanismStrequals(type_, socketTypeReq) ||
			mechanismStrequals(type_, socketTypeDealer)
	case base.ZMQ_DEALER:
		return mechanismStrequals(type_, socketTypeRep) ||
			mechanismStrequals(type_, socketTypeDealer) ||
			mechanismStrequals(type_, socketTypeRouter)
	case base.ZMQ_ROUTER:
		return mechanismStrequals(type_, socketTypeReq) ||
			mechanismStrequals(type_, socketTypeDealer) ||
			mechanismStrequals(type_, socketTypeRouter)
	case base.ZMQ_PUSH:
		return mechanismStrequals(type_, socketTypePull)
	case base.ZMQ_PULL:
		return mechanismStrequals(type_, socketTypePush)
	case base.ZMQ_PUB:
		return mechanismStrequals(type_, socketTypeSub) ||
			mechanismStrequals(type_, socketTypeXsub)
	case base.ZMQ_SUB:
		return mechanismStrequals(type_, socketTypePub) ||
			mechanismStrequals(type_, socketTypeXpub)
	case base.ZMQ_XPUB:
		return mechanismStrequals(type_, socketTypeSub) ||
			mechanismStrequals(type_, socketTypeXsub)
	case base.ZMQ_XSUB:
		return mechanismStrequals(type_, socketTypePub) ||
			mechanismStrequals(type_, socketTypeXpub)
	case base.ZMQ_PAIR:
		return mechanismStrequals(type_, socketTypePair)
	case base.ZMQ_SERVER:
		return mechanismStrequals(type_, socketTypeClient)
	case base.ZMQ_CLIENT:
		return mechanismStrequals(type_, socketTypeServer)
	case base.ZMQ_RADIO:
		return mechanismStrequals(type_, socketTypeDish)
	case base.ZMQ_DISH:
		return mechanismStrequals(type_, socketTypeRadio)
	case base.ZMQ_GATHER:
		return mechanismStrequals(type_, socketTypeScatter)
	case base.ZMQ_SCATTER:
		return mechanismStrequals(type_, socketTypeGather)
	case base.ZMQ_DGRAM:
		return mechanismStrequals(type_, socketTypeDgram)
	case base.ZMQ_PEER:
		return mechanismStrequals(type_, socketTypePeer)
	case base.ZMQ_CHANNEL:
		return mechanismStrequals(type_, socketTypeChannel)
	default:
		break
	}
	return false
}
