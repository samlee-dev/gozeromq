package plain

import (
	"math"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/security"
)

// PlainClientState is the handshake state of a PlainClient.
type PlainClientState int

const (
	PlainClientSendingHello PlainClientState = iota
	PlainClientWaitingForWelcome
	PlainClientSendingInitiate
	PlainClientWaitingForReady
	PlainClientErrorCommandReceived
	PlainClientReady
)

// PlainClient is the client side of the PLAIN security mechanism.
type PlainClient struct {
	security.MechanismBase

	state PlainClientState
}

func NewPlainClient(session *core.SessionBase, options *core.Options) *PlainClient {
	pc := &PlainClient{}
	pc.CtorPlainClient(session, options)
	return pc
}

func (pc *PlainClient) CtorPlainClient(session *core.SessionBase, options *core.Options) {
	pc.CtorMechanismBase(session, options)
	pc.SetVirtualMechanism(pc)
	pc.state = PlainClientSendingHello
}

func (pc *PlainClient) Delete() {
	pc.MechanismBase.Delete()
}

// mechanism implementation

func (pc *PlainClient) NextHandshakeCommand(msg *core.Msg) error {
	var err error

	switch pc.state {
	case PlainClientSendingHello:
		pc.ProduceHello(msg)
		pc.state = PlainClientWaitingForWelcome
	case PlainClientSendingInitiate:
		pc.ProduceInitiate(msg)
		pc.state = PlainClientWaitingForReady
	default:
		err = base.EAGAIN
	}
	return err
}

func (pc *PlainClient) ProcessHandshakeCommand(msg *core.Msg) error {
	cmdData := msg.Data()
	dataSize := msg.Size()

	var err error
	if dataSize >= plainWelcomePrefixLen &&
		string(cmdData[:plainWelcomePrefixLen]) == plainWelcomePrefix {
		err = pc.ProcessWelcome(cmdData)
	} else if dataSize >= plainReadyPrefixLen &&
		string(cmdData[:plainReadyPrefixLen]) == plainReadyPrefix {
		err = pc.ProcessReady(cmdData)
	} else if dataSize >= plainErrorPrefixLen &&
		string(cmdData[:plainErrorPrefixLen]) == plainErrorPrefix {
		err = pc.ProcessError(cmdData)
	} else {
		pc.Session.Socket().EventHandshakeFailedProtocol(
			pc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		err = base.EPROTO
	}

	if err == nil {
		base.NoError(msg.Close())
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
	}

	return err
}

func (pc *PlainClient) Status() security.MechanismStatus {
	switch pc.state {
	case PlainClientReady:
		return security.MechanismReady
	case PlainClientErrorCommandReceived:
		return security.MechanismError
	default:
		return security.MechanismHandshaking
	}
}

func (pc *PlainClient) ProduceHello(msg *core.Msg) {
	username := pc.Options.PlainUsername
	base.ZmqAssert(len(username) <= math.MaxUint8)

	password := pc.Options.PlainPassword
	base.ZmqAssert(len(password) <= math.MaxUint8)

	commandSize := plainHelloPrefixLen + plainBriefLenSize +
		len(username) + plainBriefLenSize +
		len(password)

	base.NoError(msg.InitSize(commandSize))

	ptr := msg.Data()
	copy(ptr, plainHelloPrefix)
	ptr = ptr[plainHelloPrefixLen:]

	ptr[0] = uint8(len(username))
	ptr = ptr[1:]
	copy(ptr, username)
	ptr = ptr[len(username):]

	ptr[0] = uint8(len(password))
	ptr = ptr[1:]
	copy(ptr, password)
}

// ProcessWelcome processes a WELCOME command.
func (pc *PlainClient) ProcessWelcome(cmdData []byte) error {
	dataSize := len(cmdData)

	if pc.state != PlainClientWaitingForWelcome {
		pc.Session.Socket().EventHandshakeFailedProtocol(
			pc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		return base.EPROTO
	}
	if dataSize != plainWelcomePrefixLen {
		pc.Session.Socket().EventHandshakeFailedProtocol(
			pc.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_WELCOME)
		return base.EPROTO
	}
	pc.state = PlainClientSendingInitiate
	return nil
}

func (pc *PlainClient) ProduceInitiate(msg *core.Msg) {
	pc.MakeCommandWithBasicProperties(msg, plainInitiatePrefix)
}

// ProcessReady processes a READY command and parses its metadata.
func (pc *PlainClient) ProcessReady(cmdData []byte) error {
	if pc.state != PlainClientWaitingForReady {
		pc.Session.Socket().EventHandshakeFailedProtocol(
			pc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		return base.EPROTO
	}
	err := pc.ParseMetadata(cmdData[plainReadyPrefixLen:], false)
	if err == nil {
		pc.state = PlainClientReady
	} else {
		pc.Session.Socket().EventHandshakeFailedProtocol(
			pc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_INVALID_METADATA)
	}

	return err
}

// ProcessError processes an ERROR command and handles its reason.
func (pc *PlainClient) ProcessError(cmdData []byte) error {
	dataSize := len(cmdData)

	if pc.state != PlainClientWaitingForWelcome && pc.state != PlainClientWaitingForReady {
		pc.Session.Socket().EventHandshakeFailedProtocol(
			pc.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		return base.EPROTO
	}
	const startOfErrorReason = plainErrorPrefixLen + plainBriefLenSize
	if dataSize < startOfErrorReason {
		pc.Session.Socket().EventHandshakeFailedProtocol(
			pc.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR)
		return base.EPROTO
	}
	errorReasonLen := int(cmdData[plainErrorPrefixLen])
	if errorReasonLen > dataSize-startOfErrorReason {
		pc.Session.Socket().EventHandshakeFailedProtocol(
			pc.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR)
		return base.EPROTO
	}
	errorReason := cmdData[startOfErrorReason:]
	pc.HandleErrorReason(errorReason[:errorReasonLen])
	pc.state = PlainClientErrorCommandReceived
	return nil
}
