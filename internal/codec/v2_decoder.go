package codec

import (
	"math"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// V2Decoder is the decoder for the ZMTP/2.x framing protocol. Converts data
// stream into messages.
type V2Decoder struct {
	DecoderBase[*SharedMessageMemoryAllocator]

	//  The state machine actions as method values, made once: a method
	//  value made at each step is an allocation.
	stepEightByteSizeReady func([]byte) (int, error)
	stepFlagsReady         func([]byte) (int, error)
	stepMessageReady       func([]byte) (int, error)
	stepOneByteSizeReady   func([]byte) (int, error)

	tmpbuf     [8]byte
	msgFlags   uint8
	inProgress core.Msg

	zeroCopy   bool
	maxMsgSize int64
}

func NewV2Decoder(bufsize int, maxmsgsize int64, zeroCopy bool) *V2Decoder {
	vd := &V2Decoder{}
	vd.CtorV2Decoder(bufsize, maxmsgsize, zeroCopy)
	return vd
}

func (vd *V2Decoder) CtorV2Decoder(bufsize int, maxmsgsize int64, zeroCopy bool) {
	vd.stepEightByteSizeReady = vd.EightByteSizeReady
	vd.stepFlagsReady = vd.FlagsReady
	vd.stepMessageReady = vd.MessageReady
	vd.stepOneByteSizeReady = vd.OneByteSizeReady
	vd.DecoderBase.CtorDecoderBase(NewSharedMessageMemoryAllocator(bufsize))
	vd.msgFlags = 0
	vd.zeroCopy = zeroCopy
	vd.maxMsgSize = maxmsgsize

	rc := vd.inProgress.Init()
	base.ErrnoAssert(rc == 0, nil)

	//  At the beginning, read one byte and go to FlagsReady state.
	vd.NextStep(vd.tmpbuf[:1], vd.stepFlagsReady)
}

func (vd *V2Decoder) Delete() {
	base.NoError(vd.inProgress.Close())

	vd.DecoderBase.Delete()
}

//  IDecoder interface.

func (vd *V2Decoder) Msg() *core.Msg {
	return &vd.inProgress
}

func (vd *V2Decoder) FlagsReady([]byte) (int, error) {
	vd.msgFlags = 0
	if vd.tmpbuf[0]&V2ProtocolMoreFlag != 0 {
		vd.msgFlags |= core.MsgMore
	}
	if vd.tmpbuf[0]&V2ProtocolCommandFlag != 0 {
		vd.msgFlags |= core.MsgCommand
	}

	//  The payload length is either one or eight bytes,
	//  depending on whether the 'large' bit is set.
	if vd.tmpbuf[0]&V2ProtocolLargeFlag != 0 {
		vd.NextStep(vd.tmpbuf[:8], vd.stepEightByteSizeReady)
	} else {
		vd.NextStep(vd.tmpbuf[:1], vd.stepOneByteSizeReady)
	}

	return 0, nil
}

func (vd *V2Decoder) OneByteSizeReady(readFrom []byte) (int, error) {
	return vd.SizeReady(uint64(vd.tmpbuf[0]), readFrom)
}

func (vd *V2Decoder) EightByteSizeReady(readFrom []byte) (int, error) {
	//  The payload size is encoded as 64-bit unsigned integer.
	//  The most significant byte comes first.
	msgSize := base.GetUint64(vd.tmpbuf[:])

	return vd.SizeReady(msgSize, readFrom)
}

// SizeReady starts reading the body of a message of msgSize bytes. readPos
// is the current address in the buffer: the part of the
// data given to Decode that was not used yet. It ends where the received
// data end.
func (vd *V2Decoder) SizeReady(msgSize uint64, readPos []byte) (int, error) {
	//  Message size must not exceed the maximum allowed size.
	if vd.maxMsgSize >= 0 {
		if msgSize > uint64(vd.maxMsgSize) {
			return -1, base.EMSGSIZE
		}
	}

	//  Message size must fit into an int.
	if msgSize > uint64(math.MaxInt) {
		return -1, base.EMSGSIZE
	}

	err := vd.inProgress.Close()
	base.ZmqAssert(err == nil)

	// the current message can exceed the current buffer. We have to copy the buffer
	// data into a new message and complete it in the next receive.

	allocator := vd.GetAllocator()
	//  The data passed to Decode end where the received data end (the
	//  buffer was resized to the number of bytes received), so the number
	//  of bytes left in the buffer is the length of readPos.
	if !vd.zeroCopy || msgSize > uint64(len(readPos)) {
		// a new message has started, but the size would exceed the pre-allocated arena
		// this happens every time when a message does not fit completely into the buffer
		err = vd.inProgress.InitSizeUninitialized(int(msgSize))
	} else {
		// construct message using n bytes from the buffer as storage
		// increase buffer ref count
		// if the message will be a large message, pass a valid refcnt memory location as well
		err = vd.inProgress.InitWithData(readPos[:int(msgSize)],
			SharedMessageMemoryAllocatorCallDecRef,
			allocator.Buffer(), allocator.ProvideContent(int(msgSize)))

		// For small messages, data has been copied and refcount does not have to be increased
		if vd.inProgress.IsZcmsg() {
			allocator.AdvanceContent()
			allocator.IncRef()
		}
	}

	if err != nil {
		base.ErrnoAssert(err == base.ENOMEM, err)
		rc := vd.inProgress.Init()
		base.ErrnoAssert(rc == 0, err)
		return -1, base.ENOMEM
	}

	vd.inProgress.SetFlags(vd.msgFlags)
	// this sets readPos to
	// the message data address if the data needs to be copied
	// for small message / messages exceeding the current buffer
	// or
	// to the current start address in the buffer because the message
	// was constructed to use n bytes from the address passed as argument
	vd.NextStep(vd.inProgress.Data(), vd.stepMessageReady)

	return 0, nil
}

func (vd *V2Decoder) MessageReady([]byte) (int, error) {
	//  Message is completely read. Signal this to the caller
	//  and prepare to decode next message.
	vd.NextStep(vd.tmpbuf[:1], vd.stepFlagsReady)
	return 1, nil
}
