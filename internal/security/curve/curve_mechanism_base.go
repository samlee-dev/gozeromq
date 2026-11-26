package curve

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/security"
	"github.com/samlee-dev/gozeromq/internal/sodium"
)

// CurveEncodingNonce is a CURVE message nonce.
type CurveEncodingNonce = uint64

// CurveEncoding encrypts and decrypts CURVE MESSAGE commands.
type CurveEncoding struct {
	encodeNoncePrefix string
	decodeNoncePrefix string

	cnNonce     CurveEncodingNonce
	cnPeerNonce CurveEncodingNonce

	//  Intermediary buffer used to speed up boxing and unboxing.
	cnPrecom [sodium.Crypto_box_BEFORENMBYTES]byte

	downgradeSub bool
}

func (ce *CurveEncoding) WritablePrecomBuffer() []byte {
	return ce.cnPrecom[:]
}

func (ce *CurveEncoding) PrecomBuffer() []byte {
	return ce.cnPrecom[:]
}

func (ce *CurveEncoding) GetAndIncNonce() CurveEncodingNonce {
	nonce := ce.cnNonce
	ce.cnNonce++
	return nonce
}

func (ce *CurveEncoding) SetPeerNonce(peerNonce CurveEncodingNonce) {
	ce.cnPeerNonce = peerNonce
}

// CurveMechanismBase is the part shared by the CURVE client and server.
type CurveMechanismBase struct {
	security.MechanismBase
	CurveEncoding
}

func (cmb *CurveMechanismBase) CtorCurveMechanismBase(session *core.SessionBase, options *core.Options, encodeNoncePrefix string, decodeNoncePrefix string, downgradeSub bool) {
	cmb.CtorMechanismBase(session, options)
	cmb.CtorCurveEncoding(
		encodeNoncePrefix, decodeNoncePrefix, downgradeSub)
}

// mechanism implementation

func (cmb *CurveMechanismBase) Encode(msg *core.Msg) error {
	return cmb.CurveEncoding.Encode(msg)
}

func (cmb *CurveMechanismBase) Decode(msg *core.Msg) error {
	err := cmb.CheckBasicCommandStructure(msg)
	if err != nil {
		return err
	}

	var errorEventCode int
	err = cmb.CurveEncoding.Decode(msg, &errorEventCode)
	if nil != err {
		cmb.Session.Socket().EventHandshakeFailedProtocol(
			cmb.Session.Endpoint(), errorEventCode)
	}

	return err
}

func (ce *CurveEncoding) CtorCurveEncoding(encodeNoncePrefix string, decodeNoncePrefix string, downgradeSub bool) {
	ce.encodeNoncePrefix = encodeNoncePrefix
	ce.decodeNoncePrefix = decodeNoncePrefix
	ce.cnNonce = 1
	ce.cnPeerNonce = 1
	ce.downgradeSub = downgradeSub
}

const (
	//  Right now, we only transport the lower two bit flags of core.Msg, so they
	//  are binary identical, and we can just use a bitmask to select them. If we
	//  happened to add more flags, this might change.
	curveFlagMask       = core.MsgMore | core.MsgCommand
	curveFlagsLen       = 1
	curveNoncePrefixLen = 16
	curveMessageCommand = "\x07MESSAGE"

	curveMessageCommandLen = len(curveMessageCommand)

	//  The MESSAGE command name followed by the 8-byte nonce.
	curveMessageHeaderLen = curveMessageCommandLen + 8
)

func (ce *CurveEncoding) CheckValidity(msg *core.Msg, errorEventCode *int) error {
	size := msg.Size()
	message := msg.Data()

	if size < curveMessageCommandLen ||
		string(message[:curveMessageCommandLen]) != curveMessageCommand {
		*errorEventCode = base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND
		return base.EPROTO
	}

	if size < curveMessageHeaderLen+sodium.Crypto_box_MACBYTES+curveFlagsLen {
		*errorEventCode = base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_MESSAGE
		return base.EPROTO
	}

	{
		nonce := base.GetUint64(message[curveMessageCommandLen:])
		if nonce <= ce.cnPeerNonce {
			*errorEventCode = base.ZMQ_PROTOCOL_ERROR_ZMTP_INVALID_SEQUENCE
			return base.EPROTO
		}
		ce.SetPeerNonce(nonce)
	}

	return nil
}

// Encode encrypts msg into a MESSAGE command.
func (ce *CurveEncoding) Encode(msg *core.Msg) error {
	subCancelLen := 0
	var messageNonce [sodium.Crypto_box_NONCEBYTES]byte
	copy(messageNonce[:], ce.encodeNoncePrefix[:curveNoncePrefixLen])
	base.PutUint64(messageNonce[curveNoncePrefixLen:], ce.GetAndIncNonce())

	if msg.IsSubscribe() || msg.IsCancel() {
		if ce.downgradeSub {
			subCancelLen = 1
		} else if msg.IsCancel() {
			subCancelLen = core.MsgCancelCmdNameSize
		} else {
			subCancelLen = core.MsgSubCmdNameSize
		}
	}

	mlen := curveFlagsLen + subCancelLen + msg.Size()
	messagePlaintext := make([]byte, mlen)

	flags := msg.Flags() & curveFlagMask
	messagePlaintext[0] = flags

	// For backward compatibility subscribe/cancel command messages are not stored with
	// the message flags, and are encoded in the encoder, so that messages for < 3.0 peers
	// can be encoded in the "old" 0/1 way rather than as commands.
	if subCancelLen == 1 {
		if msg.IsSubscribe() {
			messagePlaintext[curveFlagsLen] = 1
		} else {
			messagePlaintext[curveFlagsLen] = 0
		}
	} else if subCancelLen == core.MsgSubCmdNameSize {
		messagePlaintext[0] |= core.MsgCommand
		copy(messagePlaintext[curveFlagsLen:], core.SubCmdName[:core.MsgSubCmdNameSize])
	} else if subCancelLen == core.MsgCancelCmdNameSize {
		messagePlaintext[0] |= core.MsgCommand
		copy(messagePlaintext[curveFlagsLen:], core.CancelCmdName[:core.MsgCancelCmdNameSize])
	}

	if msg.Size() > 0 {
		copy(messagePlaintext[curveFlagsLen+subCancelLen:], msg.Data()[:msg.Size()])
	}

	var msgBox core.Msg
	err := msgBox.InitSize(curveMessageHeaderLen + mlen + sodium.Crypto_box_MACBYTES)
	base.ZmqAssert(err == nil)

	rc := sodium.CryptoBoxEasyAfternm(
		msgBox.Data()[curveMessageHeaderLen:],
		messagePlaintext[:mlen], messageNonce[:], ce.cnPrecom[:])
	base.ZmqAssert(rc == 0)

	msg.Move(&msgBox)

	message := msg.Data()

	copy(message, curveMessageCommand)
	copy(message[curveMessageCommandLen:], messageNonce[curveNoncePrefixLen:curveNoncePrefixLen+8])

	return nil
}

// Decode decrypts a MESSAGE command in place.
func (ce *CurveEncoding) Decode(msg *core.Msg, errorEventCode *int) error {
	err := ce.CheckValidity(msg, errorEventCode)
	if nil != err {
		return err
	}

	message := msg.Data()

	var messageNonce [sodium.Crypto_box_NONCEBYTES]byte
	copy(messageNonce[:], ce.decodeNoncePrefix[:curveNoncePrefixLen])
	copy(messageNonce[curveNoncePrefixLen:], message[curveMessageCommandLen:curveMessageCommandLen+8])

	clen := msg.Size() - curveMessageHeaderLen

	messagePlaintext := message[curveMessageHeaderLen:]

	rc := sodium.CryptoBoxOpenEasyAfternm(messagePlaintext,
		message[curveMessageHeaderLen:curveMessageHeaderLen+clen],
		messageNonce[:], ce.cnPrecom[:])

	if rc == 0 {
		flags := messagePlaintext[0]

		plaintextSize := clen - curveFlagsLen - sodium.Crypto_box_MACBYTES

		if plaintextSize > 0 {
			copy(msg.Data(), messagePlaintext[curveFlagsLen:curveFlagsLen+plaintextSize])
		}

		msg.Shrink(plaintextSize)

		msg.SetFlags(flags & curveFlagMask)
	} else {
		// CURVE I : connection key used for MESSAGE is wrong
		*errorEventCode = base.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC
		err = base.EPROTO
	}

	return err
}
