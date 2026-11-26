package security

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

const (
	zapVersion    = "1.0"
	zapVersionLen = len(zapVersion)

	zapClientId    = "1"
	zapClientIdLen = len(zapClientId)
)

// IZapClient holds the methods of a mechanism that authenticates through ZAP.
type IZapClient interface {
	IMechanism

	ReceiveAndProcessZapReply() (int, error)
	HandleZapStatusCode()
}

// ZapClient is the part of a security mechanism that talks to the ZAP
// handler.
type ZapClient struct {
	MechanismBase

	//  The most derived object; virtual methods are called through it.
	VZapClient IZapClient

	peerAddress string

	//  Status code as received from ZAP handler
	StatusCode string
}

// SetVirtualZapClient records the most derived object.
func (zc *ZapClient) SetVirtualZapClient(v IZapClient) {
	zc.VZapClient = v
	zc.Mechanism.SetVirtualMechanism(v)
}

func (zc *ZapClient) CtorZapClient(session *core.SessionBase, peerAddress string, options *core.Options) {
	zc.CtorMechanismBase(session, options)
	zc.peerAddress = peerAddress
}

// SendZapRequest sends a ZAP request with exactly one credentials frame.
func (zc *ZapClient) SendZapRequest(mechanism string, credentials []byte) {
	zc.SendZapRequestMulti(mechanism, [][]byte{credentials})
}

// SendZapRequestMulti sends a ZAP request with one credentials frame per
// element of credentials.
func (zc *ZapClient) SendZapRequestMulti(mechanism string, credentials [][]byte) {
	// WriteZapMsg cannot fail. It could only fail if the HWM was exceeded,
	// but on the ZAP socket, the HWM is disabled.

	var msg core.Msg
	credentialsCount := len(credentials)

	//  Address delimiter frame
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)
	msg.SetFlags(core.MsgMore)
	base.NoError(zc.Session.WriteZapMsg(&msg))

	//  Version frame
	base.NoError(msg.InitSize(zapVersionLen))
	copy(msg.Data(), zapVersion)
	msg.SetFlags(core.MsgMore)
	base.NoError(zc.Session.WriteZapMsg(&msg))

	//  Request ID frame
	base.NoError(msg.InitSize(zapClientIdLen))
	copy(msg.Data(), zapClientId)
	msg.SetFlags(core.MsgMore)
	base.NoError(zc.Session.WriteZapMsg(&msg))

	//  Domain frame
	base.NoError(msg.InitSize(len(zc.Options.ZapDomain)))
	copy(msg.Data(), zc.Options.ZapDomain)
	msg.SetFlags(core.MsgMore)
	base.NoError(zc.Session.WriteZapMsg(&msg))

	//  Address frame
	base.NoError(msg.InitSize(len(zc.peerAddress)))
	copy(msg.Data(), zc.peerAddress)
	msg.SetFlags(core.MsgMore)
	base.NoError(zc.Session.WriteZapMsg(&msg))

	//  Routing id frame
	base.NoError(msg.InitSize(int(zc.Options.RoutingIdSize)))
	copy(msg.Data(), zc.Options.RoutingId[:zc.Options.RoutingIdSize])
	msg.SetFlags(core.MsgMore)
	base.NoError(zc.Session.WriteZapMsg(&msg))

	//  Mechanism frame
	base.NoError(msg.InitSize(len(mechanism)))
	copy(msg.Data(), mechanism)
	if credentialsCount != 0 {
		msg.SetFlags(core.MsgMore)
	}
	base.NoError(zc.Session.WriteZapMsg(&msg))

	//  Credentials frames
	for i := 0; i < credentialsCount; i++ {
		base.NoError(msg.InitSize(len(credentials[i])))
		if i < credentialsCount-1 {
			msg.SetFlags(core.MsgMore)
		}
		copy(msg.Data(), credentials[i])
		base.NoError(zc.Session.WriteZapMsg(&msg))
	}
}

// ReceiveAndProcessZapReply returns 0 when the reply was processed, 1 when
// it is not available yet (with base.EAGAIN) and -1 with the error on error.
func (zc *ZapClient) ReceiveAndProcessZapReply() (int, error) {
	const zapReplyFrameCount = 7
	var msg [zapReplyFrameCount]core.Msg

	//  Initialize all reply frames
	for i := 0; i < zapReplyFrameCount; i++ {
		rc := msg[i].Init()
		base.ErrnoAssert(rc == 0, nil)
	}

	for i := 0; i < zapReplyFrameCount; i++ {
		err := zc.Session.ReadZapMsg(&msg[i])
		if err != nil {
			if err == base.EAGAIN {
				return 1, err
			}
			return -1, core.CloseAndReturnArray(msg[:], err)
		}
		var unexpectedMore uint8 = core.MsgMore
		if i < zapReplyFrameCount-1 {
			unexpectedMore = 0
		}
		if (msg[i].Flags() & core.MsgMore) == unexpectedMore {
			zc.Session.Socket().EventHandshakeFailedProtocol(
				zc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZAP_MALFORMED_REPLY)
			return -1, core.CloseAndReturnArray(msg[:], base.EPROTO)
		}
	}

	//  Address delimiter frame
	if msg[0].Size() > 0 {
		//  TODO can a ZAP handler produce such a message at all?
		zc.Session.Socket().EventHandshakeFailedProtocol(
			zc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZAP_UNSPECIFIED)
		return -1, core.CloseAndReturnArray(msg[:], base.EPROTO)
	}

	//  Version frame
	if msg[1].Size() != zapVersionLen ||
		string(msg[1].Data()[:zapVersionLen]) != zapVersion {
		zc.Session.Socket().EventHandshakeFailedProtocol(
			zc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZAP_BAD_VERSION)
		return -1, core.CloseAndReturnArray(msg[:], base.EPROTO)
	}

	//  Request id frame
	if msg[2].Size() != zapClientIdLen || string(msg[2].Data()[:zapClientIdLen]) != zapClientId {
		zc.Session.Socket().EventHandshakeFailedProtocol(
			zc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZAP_BAD_REQUEST_ID)
		return -1, core.CloseAndReturnArray(msg[:], base.EPROTO)
	}

	//  Status code frame, only 200, 300, 400 and 500 are valid status codes
	statusCodeData := msg[3].Data()
	if msg[3].Size() != 3 || statusCodeData[0] < '2' ||
		statusCodeData[0] > '5' || statusCodeData[1] != '0' ||
		statusCodeData[2] != '0' {
		zc.Session.Socket().EventHandshakeFailedProtocol(
			zc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZAP_INVALID_STATUS_CODE)
		return -1, core.CloseAndReturnArray(msg[:], base.EPROTO)
	}

	//  Save status code
	zc.StatusCode = string(msg[3].Data()[:3])

	//  Save user id
	zc.SetUserId(msg[5].Data())

	//  Process metadata frame
	err := zc.ParseMetadata(msg[6].Data(), true)

	if err != nil {
		zc.Session.Socket().EventHandshakeFailedProtocol(
			zc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZAP_INVALID_METADATA)
		return -1, core.CloseAndReturnArray(msg[:], base.EPROTO)
	}

	//  Close all reply frames
	for i := 0; i < zapReplyFrameCount; i++ {
		base.NoError(msg[i].Close())
	}

	zc.VZapClient.HandleZapStatusCode()

	return 0, nil
}

func (zc *ZapClient) HandleZapStatusCode() {
	//  we can assume here that StatusCode is a valid ZAP status code,
	//  i.e. 200, 300, 400 or 500
	statusCodeNumeric := 0
	switch zc.StatusCode[0] {
	case '2':
		return
	case '3':
		statusCodeNumeric = 300
	case '4':
		statusCodeNumeric = 400
	case '5':
		statusCodeNumeric = 500
	}

	zc.Session.Socket().EventHandshakeFailedAuth(
		zc.Session.Endpoint(), statusCodeNumeric)
}

// ZapClientCommonHandshakeState is the state of a ZapClientCommonHandshake.
type ZapClientCommonHandshakeState int

const (
	ZapClientCommonHandshakeWaitingForHello ZapClientCommonHandshakeState = iota
	ZapClientCommonHandshakeSendingWelcome
	ZapClientCommonHandshakeWaitingForInitiate
	ZapClientCommonHandshakeWaitingForZapReply
	ZapClientCommonHandshakeSendingReady
	ZapClientCommonHandshakeSendingError
	ZapClientCommonHandshakeErrorSent
	ZapClientCommonHandshakeReady
)

// ZapClientCommonHandshake is a ZapClient with the handshake state machine
// shared by the PLAIN and CURVE servers.
type ZapClientCommonHandshake struct {
	ZapClient

	//  Current FSM state
	State ZapClientCommonHandshakeState

	zapReplyOkState ZapClientCommonHandshakeState
}

func (zcch *ZapClientCommonHandshake) CtorZapClientCommonHandshake(session *core.SessionBase, peerAddress string, options *core.Options, zapReplyOkState ZapClientCommonHandshakeState) {
	//  The MechanismBase is constructed by CtorZapClient.
	zcch.CtorZapClient(session, peerAddress, options)
	zcch.State = ZapClientCommonHandshakeWaitingForHello
	zcch.zapReplyOkState = zapReplyOkState
}

//  IMechanism methods

func (zcch *ZapClientCommonHandshake) Status() MechanismStatus {
	if zcch.State == ZapClientCommonHandshakeReady {
		return MechanismReady
	}
	if zcch.State == ZapClientCommonHandshakeErrorSent {
		return MechanismError
	}

	return MechanismHandshaking
}

func (zcch *ZapClientCommonHandshake) ZapMsgAvailable() error {
	base.ZmqAssert(zcch.State == ZapClientCommonHandshakeWaitingForZapReply)
	rc, err := zcch.VZapClient.ReceiveAndProcessZapReply()
	if rc == -1 {
		return err
	}
	return nil
}

//  IZapClient methods

func (zcch *ZapClientCommonHandshake) HandleZapStatusCode() {
	zcch.ZapClient.HandleZapStatusCode()

	//  we can assume here that StatusCode is a valid ZAP status code,
	//  i.e. 200, 300, 400 or 500
	switch zcch.StatusCode[0] {
	case '2':
		zcch.State = zcch.zapReplyOkState
	case '3':
		//  a 300 error code (temporary failure)
		//  should NOT result in an ERROR message, but instead the
		//  client should be silently disconnected (see CURVEZMQ RFC)
		//  therefore, go immediately to state ErrorSent
		zcch.State = ZapClientCommonHandshakeErrorSent
	default:
		zcch.State = ZapClientCommonHandshakeSendingError
	}
}

func (zcch *ZapClientCommonHandshake) ReceiveAndProcessZapReply() (int, error) {
	base.ZmqAssert(zcch.State == ZapClientCommonHandshakeWaitingForZapReply)
	return zcch.ZapClient.ReceiveAndProcessZapReply()
}
