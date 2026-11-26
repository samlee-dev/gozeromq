package plain

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/security"
)

// PlainServer is the server side of the PLAIN security mechanism.
type PlainServer struct {
	security.ZapClientCommonHandshake
}

func NewPlainServer(session *core.SessionBase, peerAddress string, options *core.Options) *PlainServer {
	ps := &PlainServer{}
	ps.CtorPlainServer(session, peerAddress, options)
	return ps
}

func (ps *PlainServer) CtorPlainServer(session *core.SessionBase, peerAddress string, options *core.Options) {
	//  The MechanismBase is constructed by CtorZapClientCommonHandshake.
	ps.CtorZapClientCommonHandshake(
		session, peerAddress, options, security.ZapClientCommonHandshakeSendingWelcome)
	ps.SetVirtualZapClient(ps)

	//  Note that there is no point to PLAIN if ZAP is not set up to handle the
	//  username and password, so if ZAP is not configured it is considered a
	//  failure.
	//  Given this is a backward-incompatible change, it's behind a socket
	//  option disabled by default.
	if ps.Options.ZapEnforceDomain {
		base.ZmqAssert(ps.ZapRequired())
	}
}

func (ps *PlainServer) Delete() {
	ps.ZapClientCommonHandshake.Delete()
}

// mechanism implementation

func (ps *PlainServer) NextHandshakeCommand(msg *core.Msg) error {
	var err error

	switch ps.State {
	case security.ZapClientCommonHandshakeSendingWelcome:
		PlainServerProduceWelcome(msg)
		ps.State = security.ZapClientCommonHandshakeWaitingForInitiate
	case security.ZapClientCommonHandshakeSendingReady:
		ps.ProduceReady(msg)
		ps.State = security.ZapClientCommonHandshakeReady
	case security.ZapClientCommonHandshakeSendingError:
		ps.ProduceError(msg)
		ps.State = security.ZapClientCommonHandshakeErrorSent
	default:
		err = base.EAGAIN
	}
	return err
}

func (ps *PlainServer) ProcessHandshakeCommand(msg *core.Msg) error {
	var err error

	switch ps.State {
	case security.ZapClientCommonHandshakeWaitingForHello:
		err = ps.ProcessHello(msg)
	case security.ZapClientCommonHandshakeWaitingForInitiate:
		err = ps.ProcessInitiate(msg)
	default:
		//  TODO see comment in CurveServer.ProcessHandshakeCommand
		ps.Session.Socket().EventHandshakeFailedProtocol(
			ps.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNSPECIFIED)
		err = base.EPROTO
	}
	if err == nil {
		base.NoError(msg.Close())
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
	}
	return err
}

func (ps *PlainServer) ProcessHello(msg *core.Msg) error {
	err := ps.CheckBasicCommandStructure(msg)
	if err != nil {
		return err
	}

	ptr := msg.Data()
	bytesLeft := msg.Size()

	if bytesLeft < plainHelloPrefixLen ||
		string(ptr[:plainHelloPrefixLen]) != plainHelloPrefix {
		ps.Session.Socket().EventHandshakeFailedProtocol(
			ps.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		return base.EPROTO
	}
	ptr = ptr[plainHelloPrefixLen:]
	bytesLeft -= plainHelloPrefixLen

	if bytesLeft < 1 {
		//  PLAIN I: invalid PLAIN client, did not send username
		ps.Session.Socket().EventHandshakeFailedProtocol(
			ps.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO)
		return base.EPROTO
	}
	usernameLength := int(ptr[0])
	ptr = ptr[1:]
	bytesLeft -= 1 // the username length byte

	if bytesLeft < usernameLength {
		//  PLAIN I: invalid PLAIN client, sent malformed username
		ps.Session.Socket().EventHandshakeFailedProtocol(
			ps.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO)
		return base.EPROTO
	}
	username := string(ptr[:usernameLength])
	ptr = ptr[usernameLength:]
	bytesLeft -= usernameLength
	if bytesLeft < 1 {
		//  PLAIN I: invalid PLAIN client, did not send password
		ps.Session.Socket().EventHandshakeFailedProtocol(
			ps.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO)
		return base.EPROTO
	}

	passwordLength := int(ptr[0])
	ptr = ptr[1:]
	bytesLeft -= 1 // the password length byte
	if bytesLeft != passwordLength {
		//  PLAIN I: invalid PLAIN client, sent malformed password or
		//  extraneous data
		ps.Session.Socket().EventHandshakeFailedProtocol(
			ps.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO)
		return base.EPROTO
	}

	password := string(ptr[:passwordLength])

	//  Use ZAP protocol (RFC 27) to authenticate the user.
	err = ps.Session.ZapConnect()
	if err != nil {
		ps.Session.Socket().EventHandshakeFailedNoDetail(
			ps.Session.Endpoint(), base.EFAULT)
		return err
	}

	ps.SendZapRequest(username, password)
	ps.State = security.ZapClientCommonHandshakeWaitingForZapReply

	//  TODO actually, it is quite unlikely that we can read the ZAP
	//  reply already, but removing this has some strange side-effect
	//  (probably because the pipe's inActive flag is true until a read
	//  is attempted)
	if rc, err := ps.VZapClient.ReceiveAndProcessZapReply(); rc == -1 {
		return err
	}
	return nil
}

// PlainServerProduceWelcome initializes msg with a WELCOME command.
func PlainServerProduceWelcome(msg *core.Msg) {
	base.NoError(msg.InitSize(plainWelcomePrefixLen))
	copy(msg.Data(), plainWelcomePrefix)
}

func (ps *PlainServer) ProcessInitiate(msg *core.Msg) error {
	ptr := msg.Data()
	bytesLeft := msg.Size()

	if bytesLeft < plainInitiatePrefixLen ||
		string(ptr[:plainInitiatePrefixLen]) != plainInitiatePrefix {
		ps.Session.Socket().EventHandshakeFailedProtocol(
			ps.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		return base.EPROTO
	}
	err := ps.ParseMetadata(ptr[plainInitiatePrefixLen:], false)
	if err == nil {
		ps.State = security.ZapClientCommonHandshakeSendingReady
	}
	return err
}

func (ps *PlainServer) ProduceReady(msg *core.Msg) {
	ps.MakeCommandWithBasicProperties(msg, plainReadyPrefix)
}

func (ps *PlainServer) ProduceError(msg *core.Msg) {
	const expectedStatusCodeLen = 3
	base.ZmqAssert(len(ps.StatusCode) == expectedStatusCodeLen)
	const statusCodeLenSize = 1
	err := msg.InitSize(plainErrorPrefixLen + statusCodeLenSize +
		expectedStatusCodeLen)
	base.ZmqAssert(err == nil)
	msgData := msg.Data()
	copy(msgData, plainErrorPrefix)
	msgData[plainErrorPrefixLen] = expectedStatusCodeLen
	copy(msgData[plainErrorPrefixLen+statusCodeLenSize:], ps.StatusCode)
}

// SendZapRequest sends a ZAP request with the PLAIN username and password
// as credentials.
func (ps *PlainServer) SendZapRequest(username string, password string) {
	credentials := [][]byte{
		[]byte(username),
		[]byte(password)}
	const plainMechanismName = "PLAIN"
	ps.ZapClient.SendZapRequestMulti(
		plainMechanismName, credentials)
}
