package curve

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/security"
	"github.com/samlee-dev/gozeromq/internal/sodium"
)

// CurveClientState is the handshake state of a CurveClient.
type CurveClientState int

const (
	CurveClientSendHello CurveClientState = iota
	CurveClientExpectWelcome
	CurveClientSendInitiate
	CurveClientExpectReady
	CurveClientErrorReceived
	CurveClientConnected
)

// CurveClient is the client side of the CURVE security mechanism.
type CurveClient struct {
	CurveMechanismBase

	//  Current FSM state
	state CurveClientState

	//  CURVE protocol tools
	tools CurveClientTools
}

func NewCurveClient(session *core.SessionBase, options *core.Options, downgradeSub bool) *CurveClient {
	cc := &CurveClient{}
	cc.CtorCurveClient(session, options, downgradeSub)
	return cc
}

func (cc *CurveClient) CtorCurveClient(session *core.SessionBase, options *core.Options, downgradeSub bool) {
	//  The MechanismBase is constructed by CtorCurveMechanismBase.
	cc.CtorCurveMechanismBase(session,
		options,
		"CurveZMQMESSAGEC",
		"CurveZMQMESSAGES",
		downgradeSub)
	cc.SetVirtualMechanism(cc)
	cc.state = CurveClientSendHello
	cc.tools.CtorCurveClientTools(&options.CurvePublicKey,
		&options.CurveSecretKey,
		&options.CurveServerKey)
}

func (cc *CurveClient) Delete() {
	cc.CurveMechanismBase.Delete()
}

// mechanism implementation

func (cc *CurveClient) NextHandshakeCommand(msg *core.Msg) error {
	var err error

	switch cc.state {
	case CurveClientSendHello:
		err = cc.ProduceHello(msg)
		if err == nil {
			cc.state = CurveClientExpectWelcome
		}
	case CurveClientSendInitiate:
		err = cc.ProduceInitiate(msg)
		if err == nil {
			cc.state = CurveClientExpectReady
		}
	default:
		err = base.EAGAIN
	}
	return err
}

func (cc *CurveClient) ProcessHandshakeCommand(msg *core.Msg) error {
	msgData := msg.Data()
	msgSize := msg.Size()

	var err error
	if CurveClientToolsIsHandshakeCommandWelcome(msgData[:msgSize]) {
		err = cc.ProcessWelcome(msgData[:msgSize])
	} else if CurveClientToolsIsHandshakeCommandReady(msgData[:msgSize]) {
		err = cc.ProcessReady(msgData[:msgSize])
	} else if CurveClientToolsIsHandshakeCommandError(msgData[:msgSize]) {
		err = cc.ProcessError(msgData[:msgSize])
	} else {
		cc.Session.Socket().EventHandshakeFailedProtocol(
			cc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		err = base.EPROTO
	}

	if err == nil {
		base.NoError(msg.Close())
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
	}

	return err
}

func (cc *CurveClient) Encode(msg *core.Msg) error {
	base.ZmqAssert(cc.state == CurveClientConnected)
	return cc.CurveMechanismBase.Encode(msg)
}

func (cc *CurveClient) Decode(msg *core.Msg) error {
	base.ZmqAssert(cc.state == CurveClientConnected)
	return cc.CurveMechanismBase.Decode(msg)
}

func (cc *CurveClient) Status() security.MechanismStatus {
	if cc.state == CurveClientConnected {
		return security.MechanismReady
	}
	if cc.state == CurveClientErrorReceived {
		return security.MechanismError
	}

	return security.MechanismHandshaking
}

func (cc *CurveClient) ProduceHello(msg *core.Msg) error {
	base.NoError(msg.InitSize(200))

	rc := cc.tools.ProduceHello(msg.Data(), cc.GetAndIncNonce())
	if rc == -1 {
		cc.Session.Socket().EventHandshakeFailedProtocol(
			cc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC)

		// TODO this is somewhat inconsistent: we call InitSize, but we may
		// not close msg; i.e. we assume that msg is initialized but empty
		// (if it were non-empty, calling InitSize might cause a leak!)
		return base.EPROTO
	}

	return nil
}

// ProcessWelcome processes a WELCOME command.
func (cc *CurveClient) ProcessWelcome(msgData []byte) error {
	err := cc.tools.ProcessWelcome(msgData,
		cc.WritablePrecomBuffer())

	if err != nil {
		cc.Session.Socket().EventHandshakeFailedProtocol(
			cc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC)

		return base.EPROTO
	}

	cc.state = CurveClientSendInitiate

	return nil
}

func (cc *CurveClient) ProduceInitiate(msg *core.Msg) error {
	metadataLength := cc.BasicPropertiesLen()
	metadataPlaintext := make([]byte, metadataLength)

	cc.AddBasicProperties(metadataPlaintext[:metadataLength])

	msgSize := 113 + 128 + sodium.Crypto_box_BOXZEROBYTES + metadataLength
	base.NoError(msg.InitSize(msgSize))

	rc := cc.tools.ProduceInitiate(msg.Data()[:msgSize], cc.GetAndIncNonce(),
		metadataPlaintext[:metadataLength])

	if -1 == rc {
		cc.Session.Socket().EventHandshakeFailedProtocol(
			cc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC)

		// TODO see comment in ProduceHello
		return base.EPROTO
	}

	return nil
}

// ProcessReady processes a READY command and parses its metadata.
func (cc *CurveClient) ProcessReady(msgData []byte) error {
	msgSize := len(msgData)

	if msgSize < 30 {
		cc.Session.Socket().EventHandshakeFailedProtocol(
			cc.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_READY)
		return base.EPROTO
	}

	clen := (msgSize - 14) + sodium.Crypto_box_BOXZEROBYTES

	var readyNonce [sodium.Crypto_box_NONCEBYTES]byte
	readyPlaintext := make([]byte, sodium.Crypto_box_ZEROBYTES+clen)
	readyBox := make([]byte, sodium.Crypto_box_BOXZEROBYTES+16+clen)

	clear(readyBox[:sodium.Crypto_box_BOXZEROBYTES])
	copy(readyBox[sodium.Crypto_box_BOXZEROBYTES:], msgData[14:14+
		clen-sodium.Crypto_box_BOXZEROBYTES])

	copy(readyNonce[:], "CurveZMQREADY---")
	copy(readyNonce[16:], msgData[6:6+8])
	cc.SetPeerNonce(base.GetUint64(msgData[6:]))

	rc := sodium.CryptoBoxOpenAfternm(readyPlaintext[:clen], readyBox[:clen],
		readyNonce[:], cc.PrecomBuffer())

	if rc != 0 {
		cc.Session.Socket().EventHandshakeFailedProtocol(
			cc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC)
		return base.EPROTO
	}

	err := cc.ParseMetadata(readyPlaintext[sodium.Crypto_box_ZEROBYTES:clen], false)

	if err == nil {
		cc.state = CurveClientConnected
	} else {
		cc.Session.Socket().EventHandshakeFailedProtocol(
			cc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_INVALID_METADATA)
		err = base.EPROTO
	}

	return err
}

// ProcessError processes an ERROR command and handles its reason.
func (cc *CurveClient) ProcessError(msgData []byte) error {
	msgSize := len(msgData)

	if cc.state != CurveClientExpectWelcome && cc.state != CurveClientExpectReady {
		cc.Session.Socket().EventHandshakeFailedProtocol(
			cc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		return base.EPROTO
	}
	if msgSize < 7 {
		cc.Session.Socket().EventHandshakeFailedProtocol(
			cc.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR)
		return base.EPROTO
	}
	errorReasonLen := int(msgData[6])
	if errorReasonLen > msgSize-7 {
		cc.Session.Socket().EventHandshakeFailedProtocol(
			cc.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR)
		return base.EPROTO
	}
	errorReason := msgData[7:]
	cc.HandleErrorReason(errorReason[:errorReasonLen])
	cc.state = CurveClientErrorReceived
	return nil
}
