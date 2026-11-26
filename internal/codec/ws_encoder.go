package codec

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// WsEncoder is the encoder for the WebSocket framing protocol. Converts
// messages into data stream.
type WsEncoder struct {
	EncoderBase

	//  The state machine actions as method values, made once: a method
	//  value made at each step is an allocation.
	stepMessageReady func()
	stepSizeReady    func()

	tmpBuf    [16]byte
	mustMask  bool
	mask      [4]byte
	maskedMsg core.Msg
	isBinary  bool
}

func NewWsEncoder(bufsize int, mustMask bool) *WsEncoder {
	we := &WsEncoder{}
	we.CtorWsEncoder(bufsize, mustMask)
	return we
}

func (we *WsEncoder) CtorWsEncoder(bufsize int, mustMask bool) {
	we.stepMessageReady = we.MessageReady
	we.stepSizeReady = we.SizeReady
	we.EncoderBase.CtorEncoderBase(bufsize)
	we.mustMask = mustMask
	//  Write 0 bytes to the batch and go to MessageReady state.
	we.NextStep(nil, we.stepMessageReady, true)
	we.maskedMsg.Init()
}

func (we *WsEncoder) Delete() {
	we.maskedMsg.Close()

	we.EncoderBase.Delete()
}

func (we *WsEncoder) MessageReady() {
	offset := 0

	we.isBinary = false

	if we.InProgress().IsPing() {
		we.tmpBuf[offset] = 0x80 | byte(WsProtocolOpcodePing)
		offset++
	} else if we.InProgress().IsPong() {
		we.tmpBuf[offset] = 0x80 | byte(WsProtocolOpcodePong)
		offset++
	} else if we.InProgress().IsCloseCmd() {
		we.tmpBuf[offset] = 0x80 | byte(WsProtocolOpcodeClose)
		offset++
	} else {
		we.tmpBuf[offset] = 0x82 // Final | binary
		offset++
		we.isBinary = true
	}

	if we.mustMask {
		we.tmpBuf[offset] = 0x80
	} else {
		we.tmpBuf[offset] = 0x00
	}

	size := we.InProgress().Size()
	if we.isBinary {
		size++
	}
	//  TODO: create an opcode for subscribe/cancel
	if we.InProgress().IsSubscribe() || we.InProgress().IsCancel() {
		size++
	}

	if size <= 125 {
		we.tmpBuf[offset] |= byte(size & 127)
		offset++
	} else if size <= 0xFFFF {
		we.tmpBuf[offset] |= 126
		offset++
		we.tmpBuf[offset] = byte((size >> 8) & 0xFF)
		offset++
		we.tmpBuf[offset] = byte(size & 0xFF)
		offset++
	} else {
		we.tmpBuf[offset] |= 127
		offset++
		base.PutUint64(we.tmpBuf[offset:], uint64(size))
		offset += 8
	}

	if we.mustMask {
		random := base.GenerateRandom()
		base.PutUint32(we.tmpBuf[offset:], random)
		base.PutUint32(we.mask[:], random)
		offset += 4
	}

	maskIndex := 0
	if we.isBinary {
		//  Encode flags.
		var protocolFlags byte
		if we.InProgress().Flags()&core.MsgMore != 0 {
			protocolFlags |= WsProtocolMoreFlag
		}
		if we.InProgress().Flags()&core.MsgCommand != 0 {
			protocolFlags |= WsProtocolCommandFlag
		}

		if we.mustMask {
			we.tmpBuf[offset] = protocolFlags ^ we.mask[maskIndex]
			maskIndex++
		} else {
			we.tmpBuf[offset] = protocolFlags
		}
		offset++
	}

	//  Encode the subscribe/cancel byte.
	//  TODO: remove once there is an opcode for subscribe/cancel
	if we.InProgress().IsSubscribe() {
		if we.mustMask {
			we.tmpBuf[offset] = 1 ^ we.mask[maskIndex]
			maskIndex++
		} else {
			we.tmpBuf[offset] = 1
		}
		offset++
	} else if we.InProgress().IsCancel() {
		if we.mustMask {
			we.tmpBuf[offset] = 0 ^ we.mask[maskIndex]
			maskIndex++
		} else {
			we.tmpBuf[offset] = 0
		}
		offset++
	}

	we.NextStep(we.tmpBuf[:offset], we.stepSizeReady, false)
}

func (we *WsEncoder) SizeReady() {
	if we.mustMask {
		base.ZmqAssert(we.InProgress() != &we.maskedMsg)
		size := we.InProgress().Size()

		src := we.InProgress().Data()
		dest := src

		//  If msg is shared or data is constant we cannot mask in-place, allocate a new msg for it
		if we.InProgress().Flags()&core.MsgShared != 0 ||
			we.InProgress().IsCmsg() {
			we.maskedMsg.Close()
			we.maskedMsg.InitSize(size)
			dest = we.maskedMsg.Data()
		}

		maskIndex := 0
		if we.isBinary {
			maskIndex++
		}
		//  TODO: remove once there is an opcode for subscribe/cancel
		if we.InProgress().IsSubscribe() || we.InProgress().IsCancel() {
			maskIndex++
		}
		for i := 0; i < size; i, maskIndex = i+1, maskIndex+1 {
			dest[i] = src[i] ^ we.mask[maskIndex%4]
		}

		we.NextStep(dest[:size], we.stepMessageReady, true)
	} else {
		we.NextStep(we.InProgress().Data(), we.stepMessageReady, true)
	}
}
