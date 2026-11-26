package codec

import (
	"math"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// V1Encoder is the encoder for the ZMTP/1.0 protocol.
// Converts messages into data batches.
type V1Encoder struct {
	EncoderBase

	//  The state machine actions as method values, made once: a method
	//  value made at each step is an allocation.
	stepMessageReady func()
	stepSizeReady    func()

	tmpbuf [11]byte
}

func NewV1Encoder(bufsize int) *V1Encoder {
	ve := &V1Encoder{}
	ve.CtorV1Encoder(bufsize)
	return ve
}

func (ve *V1Encoder) CtorV1Encoder(bufsize int) {
	ve.stepMessageReady = ve.MessageReady
	ve.stepSizeReady = ve.SizeReady
	ve.EncoderBase.CtorEncoderBase(bufsize)
	//  Write 0 bytes to the batch and go to MessageReady state.
	ve.NextStep(nil, ve.stepMessageReady, true)
}

func (ve *V1Encoder) Delete() {
	ve.EncoderBase.Delete()
}

func (ve *V1Encoder) SizeReady() {
	//  Write message body into the buffer.
	ve.NextStep(ve.InProgress().Data(), ve.stepMessageReady, true)
}

func (ve *V1Encoder) MessageReady() {
	headerSize := 2 // flags byte + size byte

	//  Get the message size.
	size := ve.InProgress().Size()

	//  Account for the 'flags' byte.
	size++

	//  Account for the subscribe/cancel byte.
	if ve.InProgress().IsSubscribe() || ve.InProgress().IsCancel() {
		size++
	}

	//  For messages less than 255 bytes long, write one byte of message size.
	//  For longer messages write 0xff escape character followed by 8-byte
	//  message size. In both cases 'flags' field follows.
	if size < math.MaxUint8 {
		ve.tmpbuf[0] = byte(size)
		ve.tmpbuf[1] = ve.InProgress().Flags() & core.MsgMore
	} else {
		ve.tmpbuf[0] = math.MaxUint8
		base.PutUint64(ve.tmpbuf[1:], uint64(size))
		ve.tmpbuf[9] = ve.InProgress().Flags() & core.MsgMore
		headerSize = 10
	}

	//  Encode the subscribe/cancel byte. This is done in the encoder as
	//  opposed to when the subscribe message is created to allow different
	//  protocol behaviour on the wire in the v3.1 and legacy encoders.
	//  It results in the work being done multiple times in case the sub
	//  is sending the subscription/cancel to multiple pubs, but it cannot
	//  be avoided. This processing can be moved to xsub once support for
	//  ZMTP < 3.1 is dropped.
	if ve.InProgress().IsSubscribe() {
		ve.tmpbuf[headerSize] = 1
		headerSize++
	} else if ve.InProgress().IsCancel() {
		ve.tmpbuf[headerSize] = 0
		headerSize++
	}

	ve.NextStep(ve.tmpbuf[:headerSize], ve.stepSizeReady, false)
}
