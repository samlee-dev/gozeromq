package codec

import (
	"math"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// WsDecoder is the decoder for the WebSocket framing protocol. Converts data
// stream into messages.
type WsDecoder struct {
	DecoderBase[*SharedMessageMemoryAllocator]

	//  The state machine actions as method values, made once: a method
	//  value made at each step is an allocation.
	stepOpcodeReady        func([]byte) (int, error)
	stepSizeFirstByteReady func([]byte) (int, error)
	stepShortSizeReady     func([]byte) (int, error)
	stepLongSizeReady      func([]byte) (int, error)
	stepMaskReady          func([]byte) (int, error)
	stepFlagsReady         func([]byte) (int, error)
	stepMessageReady       func([]byte) (int, error)

	tmpbuf     [8]byte
	msgFlags   uint8
	inProgress core.Msg

	zeroCopy   bool
	maxMsgSize int64
	mustMask   bool
	size       uint64
	opcode     WsProtocolOpcode
	mask       [4]byte
}

func NewWsDecoder(bufsize int, maxmsgsize int64, zeroCopy bool, mustMask bool) *WsDecoder {
	wd := &WsDecoder{}
	wd.CtorWsDecoder(bufsize, maxmsgsize, zeroCopy, mustMask)
	return wd
}

func (wd *WsDecoder) CtorWsDecoder(bufsize int, maxmsgsize int64, zeroCopy bool, mustMask bool) {
	wd.stepOpcodeReady = wd.OpcodeReady
	wd.stepSizeFirstByteReady = wd.SizeFirstByteReady
	wd.stepShortSizeReady = wd.ShortSizeReady
	wd.stepLongSizeReady = wd.LongSizeReady
	wd.stepMaskReady = wd.MaskReady
	wd.stepFlagsReady = wd.FlagsReady
	wd.stepMessageReady = wd.MessageReady
	wd.DecoderBase.CtorDecoderBase(NewSharedMessageMemoryAllocator(bufsize))
	wd.msgFlags = 0
	wd.zeroCopy = zeroCopy
	wd.maxMsgSize = maxmsgsize
	wd.mustMask = mustMask
	wd.size = 0

	wd.tmpbuf = [8]byte{}
	rc := wd.inProgress.Init()
	base.ErrnoAssert(rc == 0, nil)

	//  At the beginning, read one byte and go to OpcodeReady state.
	wd.NextStep(wd.tmpbuf[:1], wd.stepOpcodeReady)
}

func (wd *WsDecoder) Delete() {
	base.NoError(wd.inProgress.Close())

	wd.DecoderBase.Delete()
}

//  IDecoder interface.

func (wd *WsDecoder) Msg() *core.Msg {
	return &wd.inProgress
}

// errWsDecoder is the error of the state machine actions that reject a
// frame: the engine reports it as a protocol error.
var errWsDecoder = base.EPROTO

func (wd *WsDecoder) OpcodeReady([]byte) (int, error) {
	final := (wd.tmpbuf[0] & 0x80) != 0 // final bit
	if !final {
		return -1, errWsDecoder // non final messages are not supported
	}

	wd.opcode = WsProtocolOpcode(wd.tmpbuf[0] & 0xF)

	wd.msgFlags = 0

	switch wd.opcode {
	case WsProtocolOpcodeBinary:
	case WsProtocolOpcodeClose:
		wd.msgFlags = core.MsgCommand | core.MsgCloseCmd
	case WsProtocolOpcodePing:
		wd.msgFlags = core.MsgPing | core.MsgCommand
	case WsProtocolOpcodePong:
		wd.msgFlags = core.MsgPong | core.MsgCommand
	default:
		return -1, errWsDecoder
	}

	wd.NextStep(wd.tmpbuf[:1], wd.stepSizeFirstByteReady)

	return 0, nil
}

func (wd *WsDecoder) SizeFirstByteReady(readFrom []byte) (int, error) {
	isMasked := (wd.tmpbuf[0] & 0x80) != 0

	if isMasked != wd.mustMask { // wrong mask value
		return -1, errWsDecoder
	}

	wd.size = uint64(wd.tmpbuf[0] & 0x7F)

	if wd.size < 126 {
		if wd.mustMask {
			wd.NextStep(wd.tmpbuf[:4], wd.stepMaskReady)
		} else if wd.opcode == WsProtocolOpcodeBinary {
			if wd.size == 0 {
				return -1, errWsDecoder
			}
			wd.NextStep(wd.tmpbuf[:1], wd.stepFlagsReady)
		} else {
			return wd.SizeReady(readFrom)
		}
	} else if wd.size == 126 {
		wd.NextStep(wd.tmpbuf[:2], wd.stepShortSizeReady)
	} else {
		wd.NextStep(wd.tmpbuf[:8], wd.stepLongSizeReady)
	}

	return 0, nil
}

func (wd *WsDecoder) ShortSizeReady(readFrom []byte) (int, error) {
	wd.size = uint64(wd.tmpbuf[0])<<8 | uint64(wd.tmpbuf[1])

	if wd.mustMask {
		wd.NextStep(wd.tmpbuf[:4], wd.stepMaskReady)
	} else if wd.opcode == WsProtocolOpcodeBinary {
		if wd.size == 0 {
			return -1, errWsDecoder
		}
		wd.NextStep(wd.tmpbuf[:1], wd.stepFlagsReady)
	} else {
		return wd.SizeReady(readFrom)
	}

	return 0, nil
}

func (wd *WsDecoder) LongSizeReady(readFrom []byte) (int, error) {
	//  The payload size is encoded as 64-bit unsigned integer.
	//  The most significant byte comes first.
	wd.size = base.GetUint64(wd.tmpbuf[:])

	if wd.mustMask {
		wd.NextStep(wd.tmpbuf[:4], wd.stepMaskReady)
	} else if wd.opcode == WsProtocolOpcodeBinary {
		if wd.size == 0 {
			return -1, errWsDecoder
		}
		wd.NextStep(wd.tmpbuf[:1], wd.stepFlagsReady)
	} else {
		return wd.SizeReady(readFrom)
	}

	return 0, nil
}

func (wd *WsDecoder) MaskReady(readFrom []byte) (int, error) {
	copy(wd.mask[:], wd.tmpbuf[:4])

	if wd.opcode == WsProtocolOpcodeBinary {
		if wd.size == 0 {
			return -1, errWsDecoder
		}

		wd.NextStep(wd.tmpbuf[:1], wd.stepFlagsReady)
	} else {
		return wd.SizeReady(readFrom)
	}

	return 0, nil
}

func (wd *WsDecoder) FlagsReady(readFrom []byte) (int, error) {
	var flags uint8

	if wd.mustMask {
		flags = wd.tmpbuf[0] ^ wd.mask[0]
	} else {
		flags = wd.tmpbuf[0]
	}

	if flags&WsProtocolMoreFlag != 0 {
		wd.msgFlags |= core.MsgMore
	}
	if flags&WsProtocolCommandFlag != 0 {
		wd.msgFlags |= core.MsgCommand
	}

	wd.size--

	return wd.SizeReady(readFrom)
}

// SizeReady starts reading the body of the message. readPos is the current
// address in the buffer: the part of the data given to Decode
// that was not used yet.
func (wd *WsDecoder) SizeReady(readPos []byte) (int, error) {
	//  Message size must not exceed the maximum allowed size.
	if wd.maxMsgSize >= 0 {
		if wd.size > uint64(wd.maxMsgSize) {
			return -1, base.EMSGSIZE
		}
	}

	//  Message size must fit into an int.
	if wd.size > uint64(math.MaxInt) {
		return -1, base.EMSGSIZE
	}

	err := wd.inProgress.Close()
	base.ZmqAssert(err == nil)

	// the current message can exceed the current buffer. We have to copy the buffer
	// data into a new message and complete it in the next receive.

	allocator := wd.GetAllocator()
	//  Unlike with V2Decoder, the data may not lie in the allocator's
	//  buffer: the ws engine passes the data that followed the HTTP
	//  handshake from its own read buffer. readPos ends
	//  where the received data end: it lies in the allocator's buffer iff
	//  its last byte is the last byte received there.
	if !wd.zeroCopy || !wsDecoderInBuffer(readPos, allocator) ||
		wd.size > uint64(len(readPos)) {
		// a new message has started, but the size would exceed the pre-allocated arena
		// (or readPos is in the initial handshake buffer)
		// this happens every time when a message does not fit completely into the buffer
		err = wd.inProgress.InitSizeUninitialized(int(wd.size))
	} else {
		// construct message using n bytes from the buffer as storage
		// increase buffer ref count
		// if the message will be a large message, pass a valid refcnt memory location as well
		err = wd.inProgress.InitWithData(readPos[:int(wd.size)],
			SharedMessageMemoryAllocatorCallDecRef,
			allocator.Buffer(), allocator.ProvideContent(int(wd.size)))

		// For small messages, data has been copied and refcount does not have to be increased
		if wd.inProgress.IsZcmsg() {
			allocator.AdvanceContent()
			allocator.IncRef()
		}
	}

	if err != nil {
		base.ErrnoAssert(err == base.ENOMEM, err)
		rc := wd.inProgress.Init()
		base.ErrnoAssert(rc == 0, err)
		return -1, base.ENOMEM
	}

	wd.inProgress.SetFlags(wd.msgFlags)
	// this sets readPos to
	// the message data address if the data needs to be copied
	// for small message / messages exceeding the current buffer
	// or
	// to the current start address in the buffer because the message
	// was constructed to use n bytes from the address passed as argument
	wd.NextStep(wd.inProgress.Data(), wd.stepMessageReady)

	return 0, nil
}

func (wd *WsDecoder) MessageReady([]byte) (int, error) {
	if wd.mustMask {
		maskIndex := 0
		if wd.opcode == WsProtocolOpcodeBinary {
			maskIndex = 1
		}

		data := wd.inProgress.Data()
		for i := uint64(0); i < wd.size; i, maskIndex = i+1, maskIndex+1 {
			data[i] = data[i] ^ wd.mask[maskIndex%4]
		}
	}

	//  Message is completely read. Signal this to the caller
	//  and prepare to decode next message.
	wd.NextStep(wd.tmpbuf[:1], wd.stepOpcodeReady)
	return 1, nil
}

// wsDecoderInBuffer tells whether readPos is a non-empty tail of the data
// received in the allocator's buffer (the first Size () bytes of Data ()).
func wsDecoderInBuffer(readPos []byte, allocator *SharedMessageMemoryAllocator) bool {
	if len(readPos) == 0 || allocator.Buffer() == nil {
		return false
	}
	data := allocator.Data()[:allocator.Size()]
	return len(readPos) <= len(data) &&
		&readPos[len(readPos)-1] == &data[len(data)-1]
}
