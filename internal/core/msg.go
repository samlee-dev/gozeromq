package core

import (
	"bytes"
	"sync"

	"github.com/samlee-dev/gozeromq/internal/base"
)

// Bit masks to extract the command type out of the message flags.
const CmdTypeMask = 0x1c

// MsgFreeFn is the signature of the function releasing a message buffer.
type MsgFreeFn func(data []byte, hint any)

const (
	CancelCmdName = "\x06CANCEL"
	SubCmdName    = "\x09SUBSCRIBE"
)

// MsgContent is a shared message buffer. Message data are either allocated by
// the library or stored in user-supplied memory. In the latter case, ffn
// member stores the function to be used to deallocate the data. If the buffer
// is actually shared (there are at least 2 references to it) refcnt member
// contains number of references.
type MsgContent struct {
	data   []byte
	ffn    MsgFreeFn
	hint   any
	refcnt base.AtomicCounter
	pooled bool //  data returns to the buffer pool when freed
}

// Message flags.
const (
	MsgMore    = 1 //  Followed by more parts
	MsgCommand = 2 //  Command frame (see ZMTP spec)
	//  Command types, use only bits 2-5 and compare with ==, not bitwise,
	//  a command can never be of more that one type at the same time
	MsgPing       = 4
	MsgPong       = 8
	MsgSubscribe  = 12
	MsgCancel     = 16
	MsgCloseCmd   = 20
	MsgCredential = 32
	MsgRoutingId  = 64
	MsgShared     = 128
)

const (
	//  Size in bytes of the C zmq_msg_t structure.
	MsgMsgTSize = 64

	//  Size in bytes of the largest message that is still copied around
	//  rather than being reference-counted.
	MsgMaxVsmSize = MsgMsgTSize - (8 + 3 + 16 + 4)

	MsgPingCmdNameSize   = 5  // 4PING
	MsgCancelCmdNameSize = 7  // 6CANCEL
	MsgSubCmdNameSize    = 10 // 9SUBSCRIBE
)

// Msg is a message. Its members cover all the message types; only those of the
// current type are in use. A message can be copied by assignment, which is how
// it moves through a pipe.
type Msg struct {
	metadata *base.Metadata

	//  msgTypeLmsg and msgTypeZclmsg: the shared content.
	content *MsgContent

	//  msgTypeCmsg: constant data, owned by the caller.
	cdata []byte

	//  msgTypeVsm: the data are stored in the message itself.
	vsmData [MsgMaxVsmSize]byte
	vsmSize uint8

	type_     uint8
	flags     uint8
	routingId uint32
	group     msgGroup
}

// msgGroup is the group of a message: short groups are stored inline, long
// ones in a shared msgLongGroup.
type msgGroup struct {
	type_  uint8
	sgroup [15]byte
	lgroup *msgLongGroup
}

// msgLongGroup is a reference-counted group name too long to be stored inline.
type msgLongGroup struct {
	group  [base.ZMQ_GROUP_MAX_LENGTH + 1]byte
	refcnt base.AtomicCounter
}

// Different message types.
const (
	msgTypeMin = 101
	//  VSM messages store the content in the message itself
	msgTypeVsm = 101
	//  LMSG messages store the content in a separately allocated buffer
	msgTypeLmsg = 102
	//  Delimiter messages are used in envelopes
	msgTypeDelimiter = 103
	//  CMSG messages point to constant data
	msgTypeCmsg = 104
	// zero-copy LMSG message for V2Decoder
	msgTypeZclmsg = 105
	//  Join message for RADIO/DISH
	msgTypeJoin = 106
	//  Leave message for RADIO/DISH
	msgTypeLeave = 107
	msgTypeMax   = 107
)

// Group types.
const (
	msgGroupTypeShort = iota
	msgGroupTypeLong
)

// Check returns true if the struct passed to it is a message.
func (m *Msg) Check() bool {
	return m.type_ >= msgTypeMin && m.type_ <= msgTypeMax
}

// InitWithData initialises a message with data: copied when small, otherwise
// referenced, with content as the shared buffer when it is not nil and ffn
// to release the data (constant data when ffn is nil).
func (m *Msg) InitWithData(data []byte, ffn MsgFreeFn, hint any, content *MsgContent) error {
	if len(data) < MsgMaxVsmSize {
		err := m.InitSize(len(data))

		if err == nil {
			copy(m.Data(), data)
			return nil
		}
		return err
	}
	if content != nil {
		m.InitExternalStorage(content, data, ffn, hint)
		return nil
	}
	return m.InitData(data, ffn, hint)
}

// Init initialises an empty message.
//
// Every init function starts with `*m = Msg{}`, which drops the references
// held by the members of the other message types without releasing anything.
func (m *Msg) Init() int {
	*m = Msg{}
	m.metadata = nil
	m.type_ = msgTypeVsm
	m.flags = 0
	m.vsmSize = 0
	m.group.sgroup[0] = 0
	m.group.type_ = msgGroupTypeShort
	m.routingId = 0
	return 0
}

func (m *Msg) InitSize(size int) error {
	*m = Msg{}
	if size <= MsgMaxVsmSize {
		m.metadata = nil
		m.type_ = msgTypeVsm
		m.flags = 0
		m.vsmSize = uint8(size)
		m.group.sgroup[0] = 0
		m.group.type_ = msgGroupTypeShort
		m.routingId = 0
	} else {
		m.metadata = nil
		m.type_ = msgTypeLmsg
		m.flags = 0
		m.group.sgroup[0] = 0
		m.group.type_ = msgGroupTypeShort
		m.routingId = 0
		m.content = &MsgContent{}

		m.content.data = make([]byte, size)
		m.content.ffn = nil
		m.content.hint = nil
		m.content.refcnt.Set(0)
	}
	return nil
}

func (m *Msg) InitBuffer(buf []byte) error {
	if len(buf) >= bufPoolMin {
		m.InitSize(0)
		m.type_ = msgTypeLmsg
		m.content = newPooledContent(len(buf), buf)
		return nil
	}
	if len(buf) > MsgMaxVsmSize {
		//  InitSize and a copy, without the zeroing of the buffer by
		//  make: append allocates without clearing what it copies over.
		m.InitSize(0)
		m.type_ = msgTypeLmsg
		m.content = &MsgContent{data: append([]byte(nil), buf...)}
		return nil
	}
	if err := m.InitSize(len(buf)); err != nil {
		return err
	}
	if len(buf) != 0 {
		// nil and zero size is allowed
		base.ZmqAssert(nil != buf)
		copy(m.Data(), buf)
	}
	return nil
}

// InitSizeUninitialized is InitSize without zeroing, for a caller that
// overwrites the whole data: large messages use the buffer pool.
func (m *Msg) InitSizeUninitialized(size int) error {
	if size < bufPoolMin {
		return m.InitSize(size)
	}
	m.InitSize(0)
	m.type_ = msgTypeLmsg
	m.content = newPooledContent(size, nil)
	return nil
}

func (m *Msg) InitExternalStorage(content *MsgContent, data []byte, ffn MsgFreeFn, hint any) int {
	base.ZmqAssert(nil != data)
	base.ZmqAssert(nil != content)

	*m = Msg{}
	m.metadata = nil
	m.type_ = msgTypeZclmsg
	m.flags = 0
	m.group.sgroup[0] = 0
	m.group.type_ = msgGroupTypeShort
	m.routingId = 0

	m.content = content
	m.content.data = data
	m.content.ffn = ffn
	m.content.hint = hint
	m.content.refcnt.Set(0)

	return 0
}

func (m *Msg) InitData(data []byte, ffn MsgFreeFn, hint any) error {
	//  If data is nil and size is not 0, a segfault would occur once the data
	//  is accessed
	base.ZmqAssert(data != nil || len(data) == 0)

	*m = Msg{}
	//  Initialize constant message if there's no need to deallocate
	if ffn == nil {
		m.metadata = nil
		m.type_ = msgTypeCmsg
		m.flags = 0
		m.cdata = data
		m.group.sgroup[0] = 0
		m.group.type_ = msgGroupTypeShort
		m.routingId = 0
	} else {
		m.metadata = nil
		m.type_ = msgTypeLmsg
		m.flags = 0
		m.group.sgroup[0] = 0
		m.group.type_ = msgGroupTypeShort
		m.routingId = 0
		m.content = &MsgContent{}

		m.content.data = data
		m.content.ffn = ffn
		m.content.hint = hint
		m.content.refcnt.Set(0)
	}
	return nil
}

func (m *Msg) InitDelimiter() int {
	*m = Msg{}
	m.metadata = nil
	m.type_ = msgTypeDelimiter
	m.flags = 0
	m.group.sgroup[0] = 0
	m.group.type_ = msgGroupTypeShort
	m.routingId = 0
	return 0
}

func (m *Msg) InitJoin() int {
	*m = Msg{}
	m.metadata = nil
	m.type_ = msgTypeJoin
	m.flags = 0
	m.group.sgroup[0] = 0
	m.group.type_ = msgGroupTypeShort
	m.routingId = 0
	return 0
}

func (m *Msg) InitLeave() int {
	*m = Msg{}
	m.metadata = nil
	m.type_ = msgTypeLeave
	m.flags = 0
	m.group.sgroup[0] = 0
	m.group.type_ = msgGroupTypeShort
	m.routingId = 0
	return 0
}

func (m *Msg) InitSubscribe(topic []byte) error {
	err := m.InitSize(len(topic))
	if err == nil {
		m.SetFlags(MsgSubscribe)

		//  We explicitly allow a nil subscription with size zero
		if len(topic) != 0 {
			base.ZmqAssert(topic != nil)
			copy(m.Data(), topic)
		}
	}
	return err
}

func (m *Msg) InitCancel(topic []byte) error {
	err := m.InitSize(len(topic))
	if err == nil {
		m.SetFlags(MsgCancel)

		//  We explicitly allow a nil subscription with size zero
		if len(topic) != 0 {
			base.ZmqAssert(topic != nil)
			copy(m.Data(), topic)
		}
	}
	return err
}

func (m *Msg) Close() error {
	//  Check the validity of the message.
	if !m.Check() {
		return base.EFAULT
	}

	if m.type_ == msgTypeLmsg {
		//  If the content is not shared, or if it is shared and the reference
		//  count has dropped to zero, deallocate it.
		if m.flags&MsgShared == 0 || !m.content.refcnt.Sub(1) {
			if m.content.ffn != nil {
				m.content.ffn(m.content.data, m.content.hint)
			}
			if m.content.pooled {
				putBuf(m.content)
			}
			m.content = nil
		}
	}

	if m.IsZcmsg() {
		base.ZmqAssert(m.content.ffn != nil)

		//  If the content is not shared, or if it is shared and the reference
		//  count has dropped to zero, deallocate it.
		if m.flags&MsgShared == 0 || !m.content.refcnt.Sub(1) {
			m.content.ffn(m.content.data, m.content.hint)
		}
	}

	if m.metadata != nil {
		if m.metadata.DropRef() {
			m.metadata = nil
		}
		m.metadata = nil
	}

	if m.group.type_ == msgGroupTypeLong {
		if !m.group.lgroup.refcnt.Sub(1) {
			m.group.lgroup = nil
		}
	}

	//  Make the message invalid.
	m.type_ = 0

	return nil
}

func (m *Msg) Move(src *Msg) error {
	//  Check the validity of the source.
	if !src.Check() {
		return base.EFAULT
	}

	if err := m.Close(); err != nil {
		return err
	}

	*m = *src

	src.Init()

	return nil
}

func (m *Msg) Copy(src *Msg) error {
	//  Check the validity of the source.
	if !src.Check() {
		return base.EFAULT
	}

	if err := m.Close(); err != nil {
		return err
	}

	// The initial reference count, when a non-shared message is initially
	// shared (between the original and the copy we create here).
	const initialSharedRefcnt = 2

	if src.IsLmsg() || src.IsZcmsg() {
		//  One reference is added to shared messages. Non-shared messages
		//  are turned into shared messages.
		if src.Flags()&MsgShared != 0 {
			src.Refcnt().Add(1)
		} else {
			src.SetFlags(MsgShared)
			src.Refcnt().Set(initialSharedRefcnt)
		}
	}

	if src.metadata != nil {
		src.metadata.AddRef()
	}

	if src.group.type_ == msgGroupTypeLong {
		src.group.lgroup.refcnt.Add(1)
	}

	*m = *src

	return nil
}

// Data returns the message data; the slice has length Size().
func (m *Msg) Data() []byte {
	//  Check the validity of the message.
	base.ZmqAssert(m.Check())

	switch m.type_ {
	case msgTypeVsm:
		return m.vsmData[:m.vsmSize]
	case msgTypeLmsg:
		return m.content.data
	case msgTypeCmsg:
		return m.cdata
	case msgTypeZclmsg:
		return m.content.data
	default:
		base.ZmqAssert(false)
		return nil
	}
}

func (m *Msg) Size() int {
	//  Check the validity of the message.
	base.ZmqAssert(m.Check())

	switch m.type_ {
	case msgTypeVsm:
		return int(m.vsmSize)
	case msgTypeLmsg:
		return len(m.content.data)
	case msgTypeZclmsg:
		return len(m.content.data)
	case msgTypeCmsg:
		return len(m.cdata)
	default:
		base.ZmqAssert(false)
		return 0
	}
}

func (m *Msg) Shrink(newSize int) {
	//  Check the validity of the message.
	base.ZmqAssert(m.Check())
	base.ZmqAssert(newSize <= m.Size())

	switch m.type_ {
	case msgTypeVsm:
		m.vsmSize = uint8(newSize)
	case msgTypeLmsg:
		m.content.data = m.content.data[:newSize]
	case msgTypeZclmsg:
		m.content.data = m.content.data[:newSize]
	case msgTypeCmsg:
		m.cdata = m.cdata[:newSize]
	default:
		base.ZmqAssert(false)
	}
}

func (m *Msg) Flags() uint8 {
	return m.flags
}

func (m *Msg) SetFlags(flags uint8) {
	m.flags |= flags
}

func (m *Msg) ResetFlags(flags uint8) {
	m.flags &= ^flags
}

func (m *Msg) Metadata() *base.Metadata {
	return m.metadata
}

func (m *Msg) SetMetadata(metadata *base.Metadata) {
	base.ZmqAssert(metadata != nil)
	base.ZmqAssert(m.metadata == nil)
	metadata.AddRef()
	m.metadata = metadata
}

func (m *Msg) ResetMetadata() {
	if m.metadata != nil {
		if m.metadata.DropRef() {
			m.metadata = nil
		}
		m.metadata = nil
	}
}

func (m *Msg) IsRoutingId() bool {
	return (m.flags & MsgRoutingId) == MsgRoutingId
}

func (m *Msg) IsCredential() bool {
	return (m.flags & MsgCredential) == MsgCredential
}

func (m *Msg) IsDelimiter() bool {
	return m.type_ == msgTypeDelimiter
}

func (m *Msg) IsVsm() bool {
	return m.type_ == msgTypeVsm
}

func (m *Msg) IsCmsg() bool {
	return m.type_ == msgTypeCmsg
}

func (m *Msg) IsLmsg() bool {
	return m.type_ == msgTypeLmsg
}

func (m *Msg) IsZcmsg() bool {
	return m.type_ == msgTypeZclmsg
}

func (m *Msg) IsJoin() bool {
	return m.type_ == msgTypeJoin
}

func (m *Msg) IsLeave() bool {
	return m.type_ == msgTypeLeave
}

func (m *Msg) IsPing() bool {
	return (m.flags & CmdTypeMask) == MsgPing
}

func (m *Msg) IsPong() bool {
	return (m.flags & CmdTypeMask) == MsgPong
}

func (m *Msg) IsCloseCmd() bool {
	return (m.flags & CmdTypeMask) == MsgCloseCmd
}

//  These are called on each message received by SessionBase, so get them
//  inlined to avoid the overhead of 2 function calls per msg

func (m *Msg) IsSubscribe() bool {
	return (m.flags & CmdTypeMask) == MsgSubscribe
}

func (m *Msg) IsCancel() bool {
	return (m.flags & CmdTypeMask) == MsgCancel
}

func (m *Msg) CommandBodySize() int {
	if m.IsPing() || m.IsPong() {
		return m.Size() - MsgPingCmdNameSize
	} else if m.Flags()&MsgCommand == 0 && (m.IsSubscribe() || m.IsCancel()) {
		return m.Size()
	} else if m.IsSubscribe() {
		return m.Size() - MsgSubCmdNameSize
	} else if m.IsCancel() {
		return m.Size() - MsgCancelCmdNameSize
	}

	return 0
}

// CommandBody returns the body of the command; the slice has length
// CommandBodySize().
func (m *Msg) CommandBody() []byte {
	var data []byte

	if m.IsPing() || m.IsPong() {
		data = m.Data()[MsgPingCmdNameSize:]
	} else if m.Flags()&MsgCommand == 0 && (m.IsSubscribe() || m.IsCancel()) {
		//  With inproc, command flag is not set for sub/cancel
		data = m.Data()
	} else if m.IsSubscribe() {
		data = m.Data()[MsgSubCmdNameSize:]
	} else if m.IsCancel() {
		data = m.Data()[MsgCancelCmdNameSize:]
	}

	return data
}

// AddRefs: after calling this function you can copy the message by assignment
// refs times. No need to call Copy.
func (m *Msg) AddRefs(refs int) {
	base.ZmqAssert(refs >= 0)

	//  Operation not supported for messages with metadata.
	base.ZmqAssert(m.metadata == nil)

	//  No copies required.
	if refs == 0 {
		return
	}

	//  VSMs, CMSGS and delimiters can be copied straight away. The only
	//  message type that needs special care are long messages.
	if m.type_ == msgTypeLmsg || m.IsZcmsg() {
		if m.flags&MsgShared != 0 {
			m.Refcnt().Add(uint32(refs))
		} else {
			m.Refcnt().Set(uint32(refs + 1))
			m.flags |= MsgShared
		}
	}
}

// RmRefs removes references previously added by AddRefs. If the number of
// references drops to 0, the message is closed and false is returned.
func (m *Msg) RmRefs(refs int) bool {
	base.ZmqAssert(refs >= 0)

	//  Operation not supported for messages with metadata.
	base.ZmqAssert(m.metadata == nil)

	//  No copies required.
	if refs == 0 {
		return true
	}

	//  If there's only one reference close the message.
	if (m.type_ != msgTypeZclmsg && m.type_ != msgTypeLmsg) || m.flags&MsgShared == 0 {
		m.Close()
		return false
	}

	//  The only message type that needs special care are long and zcopy messages.
	if m.type_ == msgTypeLmsg && !m.content.refcnt.Sub(uint32(refs)) {
		if m.content.ffn != nil {
			m.content.ffn(m.content.data, m.content.hint)
		}
		m.content = nil

		return false
	}

	if m.IsZcmsg() && !m.content.refcnt.Sub(uint32(refs)) {
		// storage for rfcnt is provided externally
		if m.content.ffn != nil {
			m.content.ffn(m.content.data, m.content.hint)
		}

		return false
	}

	return true
}

func (m *Msg) RoutingId() uint32 {
	return m.routingId
}

func (m *Msg) SetRoutingId(routingId uint32) error {
	if routingId != 0 {
		m.routingId = routingId
		return nil
	}
	return base.EINVAL
}

func (m *Msg) ResetRoutingId() int {
	m.routingId = 0
	return 0
}

// Group returns the group as a string.
func (m *Msg) Group() string {
	if m.group.type_ == msgGroupTypeLong {
		return msgCString(m.group.lgroup.group[:])
	}
	return msgCString(m.group.sgroup[:])
}

// SetGroup sets the group, cut at the first zero byte and at
// ZMQ_GROUP_MAX_LENGTH bytes.
func (m *Msg) SetGroup(group string) error {
	length := 0
	for length < base.ZMQ_GROUP_MAX_LENGTH && length < len(group) && group[length] != 0 {
		length++
	}

	return m.SetGroupWithLength([]byte(group[:length]))
}

// SetGroupWithLength sets the group; EINVAL if it is longer than
// ZMQ_GROUP_MAX_LENGTH.
func (m *Msg) SetGroupWithLength(group []byte) error {
	length := len(group)
	if length > base.ZMQ_GROUP_MAX_LENGTH {
		return base.EINVAL
	}

	if length > 14 {
		m.group.type_ = msgGroupTypeLong
		m.group.lgroup = &msgLongGroup{}
		m.group.lgroup.refcnt.Set(1)
		copy(m.group.lgroup.group[:], group)
		m.group.lgroup.group[length] = 0
	} else {
		copy(m.group.sgroup[:], group)
		m.group.sgroup[length] = 0
	}

	return nil
}

func (m *Msg) Refcnt() *base.AtomicCounter {
	switch m.type_ {
	case msgTypeLmsg:
		return &m.content.refcnt
	case msgTypeZclmsg:
		return &m.content.refcnt
	default:
		base.ZmqAssert(false)
		return nil
	}
}

// msgCString returns the zero-terminated string stored in a byte array.
func msgCString(s []byte) string {
	n := bytes.IndexByte(s, 0)
	if n < 0 {
		n = len(s)
	}
	return string(s[:n])
}

// CloseAndReturn closes the message and returns echo, the error the caller
// reports.
func CloseAndReturn(msg *Msg, echo error) error {
	err := msg.Close()
	base.NoError(err)
	return echo
}

// CloseAndReturnArray closes the messages and returns echo.
func CloseAndReturnArray(msg []Msg, echo error) error {
	for i := range msg {
		CloseAndReturn(&msg[i], nil)
	}
	return echo
}

// DetachData returns the data of a message for the caller to keep: the
// message's own buffer when nobody else can see it (allocated by Go for
// this message, not shared with other messages, not external), so that no
// copy is made; a copy otherwise. The message must still be closed; its
// data must not be used any more.
func (m *Msg) DetachData() []byte {
	if m.type_ == msgTypeLmsg && m.flags&MsgShared == 0 && m.content.ffn == nil {
		data := m.content.data
		m.content.data = nil
		m.content.pooled = false
		return data
	}
	src := m.Data()
	data := make([]byte, len(src))
	copy(data, src)
	return data
}

// msgPool holds the messages of GetMsg. A message that is passed to the
// socket layer escapes to the heap (it goes through interface calls), so a
// message declared on the stack is an allocation per call.
var msgPool = sync.Pool{New: func() any { return new(Msg) }}

// GetMsg returns a message from a pool, to be initialised, used, closed and
// given back with PutMsg.
func GetMsg() *Msg {
	return msgPool.Get().(*Msg)
}

// PutMsg gives a closed (or moved-from) message back to the pool.
func PutMsg(msg *Msg) {
	*msg = Msg{}
	msgPool.Put(msg)
}
