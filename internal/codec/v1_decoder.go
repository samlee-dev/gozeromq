package codec

import (
	"math"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// V1Decoder is the decoder for the ZMTP/1.0 protocol.
// Converts data batches into messages.
type V1Decoder struct {
	DecoderBase[*CSingleAllocator]

	//  The state machine actions as method values, made once: a method
	//  value made at each step is an allocation.
	stepEightByteSizeReady func([]byte) (int, error)
	stepFlagsReady         func([]byte) (int, error)
	stepMessageReady       func([]byte) (int, error)
	stepOneByteSizeReady   func([]byte) (int, error)

	tmpbuf     [8]byte
	inProgress core.Msg

	maxMsgSize int64
}

func NewV1Decoder(bufsize int, maxmsgsize int64) *V1Decoder {
	vd := &V1Decoder{}
	vd.CtorV1Decoder(bufsize, maxmsgsize)
	return vd
}

func (vd *V1Decoder) CtorV1Decoder(bufsize int, maxmsgsize int64) {
	vd.stepEightByteSizeReady = vd.EightByteSizeReady
	vd.stepFlagsReady = vd.FlagsReady
	vd.stepMessageReady = vd.MessageReady
	vd.stepOneByteSizeReady = vd.OneByteSizeReady
	vd.DecoderBase.CtorDecoderBase(NewCSingleAllocator(bufsize))
	vd.maxMsgSize = maxmsgsize

	rc := vd.inProgress.Init()
	base.ErrnoAssert(rc == 0, nil)

	//  At the beginning, read one byte and go to OneByteSizeReady state.
	vd.NextStep(vd.tmpbuf[:1], vd.stepOneByteSizeReady)
}

func (vd *V1Decoder) Delete() {
	base.NoError(vd.inProgress.Close())

	vd.DecoderBase.Delete()
}

func (vd *V1Decoder) Msg() *core.Msg {
	return &vd.inProgress
}

func (vd *V1Decoder) OneByteSizeReady([]byte) (int, error) {
	//  First byte of size is read. If it is UCHAR_MAX (0xff) read 8-byte size.
	//  Otherwise allocate the buffer for message data and read the
	//  message data into it.
	if vd.tmpbuf[0] == math.MaxUint8 {
		vd.NextStep(vd.tmpbuf[:8], vd.stepEightByteSizeReady)
	} else {
		//  There has to be at least one byte (the flags) in the message).
		if vd.tmpbuf[0] == 0 {
			return -1, base.EPROTO
		}

		if vd.maxMsgSize >= 0 && int64(vd.tmpbuf[0])-1 > vd.maxMsgSize {
			return -1, base.EMSGSIZE
		}

		err := vd.inProgress.Close()
		base.ZmqAssert(err == nil)
		err = vd.inProgress.InitSize(int(vd.tmpbuf[0]) - 1)
		if err != nil {
			base.ErrnoAssert(err == base.ENOMEM, err)
			rc := vd.inProgress.Init()
			base.ErrnoAssert(rc == 0, err)
			return -1, base.ENOMEM
		}

		vd.NextStep(vd.tmpbuf[:1], vd.stepFlagsReady)
	}
	return 0, nil
}

func (vd *V1Decoder) EightByteSizeReady([]byte) (int, error) {
	//  8-byte payload length is read. Allocate the buffer
	//  for message body and read the message data into it.
	payloadLength := base.GetUint64(vd.tmpbuf[:])

	//  There has to be at least one byte (the flags) in the message).
	if payloadLength == 0 {
		return -1, base.EPROTO
	}

	//  Message size must not exceed the maximum allowed size.
	if vd.maxMsgSize >= 0 && payloadLength-1 > uint64(vd.maxMsgSize) {
		return -1, base.EMSGSIZE
	}

	//  Message size must fit into an int.
	if payloadLength-1 > uint64(math.MaxInt) {
		return -1, base.EMSGSIZE
	}

	msgSize := int(payloadLength - 1)

	err := vd.inProgress.Close()
	base.ZmqAssert(err == nil)
	err = vd.inProgress.InitSizeUninitialized(msgSize)
	if err != nil {
		base.ErrnoAssert(err == base.ENOMEM, err)
		rc := vd.inProgress.Init()
		base.ErrnoAssert(rc == 0, err)
		return -1, base.ENOMEM
	}

	vd.NextStep(vd.tmpbuf[:1], vd.stepFlagsReady)
	return 0, nil
}

func (vd *V1Decoder) FlagsReady([]byte) (int, error) {
	//  Store the flags from the wire into the message structure.
	vd.inProgress.SetFlags(vd.tmpbuf[0] & core.MsgMore)

	vd.NextStep(vd.inProgress.Data(), vd.stepMessageReady)

	return 0, nil
}

func (vd *V1Decoder) MessageReady([]byte) (int, error) {
	//  Message is completely read. Push it further and start reading
	//  new message. (inProgress is a 0-byte message after this point.)
	vd.NextStep(vd.tmpbuf[:1], vd.stepOneByteSizeReady)
	return 1, nil
}
