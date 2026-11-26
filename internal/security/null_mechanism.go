package security

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

const (
	nullMechanismErrorCommandName    = "\x05ERROR"
	nullMechanismErrorCommandNameLen = len(nullMechanismErrorCommandName)
	nullMechanismErrorReasonLenSize  = 1

	nullMechanismReadyCommandName    = "\x05READY"
	nullMechanismReadyCommandNameLen = len(nullMechanismReadyCommandName)
)

// NullMechanism is the NULL security mechanism.
type NullMechanism struct {
	ZapClient

	readyCommandSent     bool
	errorCommandSent     bool
	readyCommandReceived bool
	errorCommandReceived bool
	zapRequestSent       bool
	zapReplyReceived     bool
}

func NewNullMechanism(session *core.SessionBase, peerAddress string, options *core.Options) *NullMechanism {
	nm := &NullMechanism{}
	nm.CtorNullMechanism(session, peerAddress, options)
	return nm
}

func (nm *NullMechanism) CtorNullMechanism(session *core.SessionBase, peerAddress string, options *core.Options) {
	//  The MechanismBase is constructed by CtorZapClient.
	nm.CtorZapClient(session, peerAddress, options)
	nm.SetVirtualZapClient(nm)
	nm.readyCommandSent = false
	nm.errorCommandSent = false
	nm.readyCommandReceived = false
	nm.errorCommandReceived = false
	nm.zapRequestSent = false
	nm.zapReplyReceived = false
}

func (nm *NullMechanism) Delete() {
	nm.ZapClient.Delete()
}

// mechanism implementation

func (nm *NullMechanism) NextHandshakeCommand(msg *core.Msg) error {
	if nm.readyCommandSent || nm.errorCommandSent {
		return base.EAGAIN
	}

	if nm.ZapRequired() && !nm.zapReplyReceived {
		if nm.zapRequestSent {
			return base.EAGAIN
		}
		//  Given this is a backward-incompatible change, it's behind a socket
		//  option disabled by default.
		err := nm.Session.ZapConnect()
		if err != nil && nm.Options.ZapEnforceDomain {
			nm.Session.Socket().EventHandshakeFailedNoDetail(
				nm.Session.Endpoint(), base.EFAULT)
			return err
		}
		if err == nil {
			nm.SendZapRequest()
			nm.zapRequestSent = true

			//  TODO actually, it is quite unlikely that we can read the ZAP
			//  reply already, but removing this has some strange side-effect
			//  (probably because the pipe's inActive flag is true until a read
			//  is attempted)
			//  (1, base.EAGAIN when the reply is not available yet.)
			if rc, err := nm.VZapClient.ReceiveAndProcessZapReply(); rc != 0 {
				return err
			}

			nm.zapReplyReceived = true
		}
	}

	if nm.zapReplyReceived && nm.StatusCode != "200" {
		nm.errorCommandSent = true
		if nm.StatusCode != "300" {
			const statusCodeLen = 3
			err := msg.InitSize(
				nullMechanismErrorCommandNameLen + nullMechanismErrorReasonLenSize + statusCodeLen)
			base.ZmqAssert(err == nil)
			msgData := msg.Data()
			copy(msgData, nullMechanismErrorCommandName)
			msgData = msgData[nullMechanismErrorCommandNameLen:]
			msgData[0] = statusCodeLen
			msgData = msgData[nullMechanismErrorReasonLenSize:]
			copy(msgData, nm.StatusCode[:statusCodeLen])
			return nil
		}
		return base.EAGAIN
	}

	nm.MakeCommandWithBasicProperties(msg, nullMechanismReadyCommandName)

	nm.readyCommandSent = true

	return nil
}

func (nm *NullMechanism) ProcessHandshakeCommand(msg *core.Msg) error {
	if nm.readyCommandReceived || nm.errorCommandReceived {
		nm.Session.Socket().EventHandshakeFailedProtocol(
			nm.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		return base.EPROTO
	}

	cmdData := msg.Data()
	dataSize := msg.Size()

	var err error
	if dataSize >= nullMechanismReadyCommandNameLen &&
		string(cmdData[:nullMechanismReadyCommandNameLen]) == nullMechanismReadyCommandName {
		err = nm.ProcessReadyCommand(cmdData)
	} else if dataSize >= nullMechanismErrorCommandNameLen &&
		string(cmdData[:nullMechanismErrorCommandNameLen]) == nullMechanismErrorCommandName {
		err = nm.ProcessErrorCommand(cmdData)
	} else {
		nm.Session.Socket().EventHandshakeFailedProtocol(
			nm.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		err = base.EPROTO
	}

	if err == nil {
		base.NoError(msg.Close())
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
	}
	return err
}

// ProcessReadyCommand parses the metadata of a READY command.
func (nm *NullMechanism) ProcessReadyCommand(cmdData []byte) error {
	nm.readyCommandReceived = true
	return nm.ParseMetadata(cmdData[nullMechanismReadyCommandNameLen:], false)
}

// ProcessErrorCommand parses an ERROR command and handles its reason.
func (nm *NullMechanism) ProcessErrorCommand(cmdData []byte) error {
	dataSize := len(cmdData)
	const fixedPrefixSize = nullMechanismErrorCommandNameLen + nullMechanismErrorReasonLenSize
	if dataSize < fixedPrefixSize {
		nm.Session.Socket().EventHandshakeFailedProtocol(
			nm.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR)

		return base.EPROTO
	}
	errorReasonLen := int(cmdData[nullMechanismErrorCommandNameLen])
	if errorReasonLen > dataSize-fixedPrefixSize {
		nm.Session.Socket().EventHandshakeFailedProtocol(
			nm.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR)

		return base.EPROTO
	}
	errorReason := cmdData[fixedPrefixSize:]
	nm.HandleErrorReason(errorReason[:errorReasonLen])
	nm.errorCommandReceived = true
	return nil
}

func (nm *NullMechanism) ZapMsgAvailable() error {
	if nm.zapReplyReceived {
		return base.EFSM
	}
	rc, err := nm.VZapClient.ReceiveAndProcessZapReply()
	if rc == 0 {
		nm.zapReplyReceived = true
	}
	if rc == -1 {
		return err
	}
	return nil
}

func (nm *NullMechanism) Status() MechanismStatus {
	if nm.readyCommandSent && nm.readyCommandReceived {
		return MechanismReady
	}

	commandSent := nm.readyCommandSent || nm.errorCommandSent
	commandReceived := nm.readyCommandReceived || nm.errorCommandReceived
	if commandSent && commandReceived {
		return MechanismError
	}
	return MechanismHandshaking
}

// SendZapRequest sends a ZAP request for the NULL mechanism, which carries no
// credentials.
func (nm *NullMechanism) SendZapRequest() {
	nm.ZapClient.SendZapRequestMulti("NULL", nil)
}
