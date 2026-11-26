package codec

import (
	"math"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// V31Encoder is the encoder for the ZMTP/3.1 framing protocol.
// Converts messages into data stream.
type V31Encoder struct {
	EncoderBase

	//  The state machine actions as method values, made once: a method
	//  value made at each step is an allocation.
	stepMessageReady func()
	stepSizeReady    func()

	tmpBuf [9 + core.MsgSubCmdNameSize]byte
}

func NewV31Encoder(bufsize int) *V31Encoder {
	ve := &V31Encoder{}
	ve.CtorV31Encoder(bufsize)
	return ve
}

func (ve *V31Encoder) CtorV31Encoder(bufsize int) {
	ve.stepMessageReady = ve.MessageReady
	ve.stepSizeReady = ve.SizeReady
	ve.EncoderBase.CtorEncoderBase(bufsize)
	//  Write 0 bytes to the batch and go to MessageReady state.
	ve.NextStep(nil, ve.stepMessageReady, true)
}

func (ve *V31Encoder) Delete() {
	ve.EncoderBase.Delete()
}

func (ve *V31Encoder) MessageReady() {
	//  Encode flags.
	size := ve.InProgress().Size()
	headerSize := 2 // flags byte + size byte
	protocolFlags := &ve.tmpBuf[0]
	*protocolFlags = 0
	if ve.InProgress().Flags()&core.MsgMore != 0 {
		*protocolFlags |= V2ProtocolMoreFlag
	}
	if ve.InProgress().Flags()&core.MsgCommand != 0 ||
		ve.InProgress().IsSubscribe() || ve.InProgress().IsCancel() {
		*protocolFlags |= V2ProtocolCommandFlag
		if ve.InProgress().IsSubscribe() {
			size += core.MsgSubCmdNameSize
		} else if ve.InProgress().IsCancel() {
			size += core.MsgCancelCmdNameSize
		}
	}
	// Calculate large_flag after command_flag. Subscribe or cancel commands
	// increase the message size.
	if size > math.MaxUint8 {
		*protocolFlags |= V2ProtocolLargeFlag
	}

	//  Encode the message length. For messages less then 256 bytes,
	//  the length is encoded as 8-bit unsigned integer. For larger
	//  messages, 64-bit unsigned integer in network byte order is used.
	if size > math.MaxUint8 {
		base.PutUint64(ve.tmpBuf[1:], uint64(size))
		headerSize = 9 // flags byte + size 8 bytes
	} else {
		ve.tmpBuf[1] = uint8(size)
	}

	//  Encode the sub/cancel command string. This is done in the encoder as
	//  opposed to when the subscribe message is created to allow different
	//  protocol behaviour on the wire in the v3.1 and legacy encoders.
	//  It results in the work being done multiple times in case the sub
	//  is sending the subscription/cancel to multiple pubs, but it cannot
	//  be avoided. This processing can be moved to xsub once support for
	//  ZMTP < 3.1 is dropped.
	if ve.InProgress().IsSubscribe() {
		copy(ve.tmpBuf[headerSize:], core.SubCmdName[:core.MsgSubCmdNameSize])
		headerSize += core.MsgSubCmdNameSize
	} else if ve.InProgress().IsCancel() {
		copy(ve.tmpBuf[headerSize:], core.CancelCmdName[:core.MsgCancelCmdNameSize])
		headerSize += core.MsgCancelCmdNameSize
	}

	ve.NextStep(ve.tmpBuf[:headerSize], ve.stepSizeReady, false)
}

func (ve *V31Encoder) SizeReady() {
	//  Write message body into the buffer.
	ve.NextStep(ve.InProgress().Data(), ve.stepMessageReady, true)
}
