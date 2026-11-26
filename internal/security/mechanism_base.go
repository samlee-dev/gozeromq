package security

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// MechanismBase is the part of a security mechanism that is bound to a
// session. It has no virtual method of its own: the most derived object is
// recorded with SetVirtualMechanism.
type MechanismBase struct {
	Mechanism

	Session *core.SessionBase
}

func (mb *MechanismBase) CtorMechanismBase(session *core.SessionBase, options *core.Options) {
	mb.CtorMechanism(options)
	mb.Session = session
}

func (mb *MechanismBase) CheckBasicCommandStructure(msg *core.Msg) error {
	if msg.Size() <= 1 ||
		msg.Size() <= int(msg.Data()[0]) {
		mb.Session.Socket().EventHandshakeFailedProtocol(
			mb.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_UNSPECIFIED)
		return base.EPROTO
	}
	return nil
}

// HandleErrorReason emits an authentication failure event when errorReason
// is a ZAP error status code (300, 400 or 500).
func (mb *MechanismBase) HandleErrorReason(errorReason []byte) {
	const statusCodeLen = 3
	const zeroDigit = '0'
	const significantDigitIndex = 0
	const firstZeroDigitIndex = 1
	const secondZeroDigitIndex = 2
	const factor = 100
	if len(errorReason) == statusCodeLen &&
		errorReason[firstZeroDigitIndex] == zeroDigit &&
		errorReason[secondZeroDigitIndex] == zeroDigit &&
		errorReason[significantDigitIndex] >= '3' &&
		errorReason[significantDigitIndex] <= '5' {
		// it is a ZAP error status code (300, 400 or 500), so emit an authentication failure event
		mb.Session.Socket().EventHandshakeFailedAuth(
			mb.Session.Endpoint(),
			int(errorReason[significantDigitIndex]-zeroDigit)*factor)
	} else {
		// this is a violation of the ZAP protocol
		// TODO base.ZmqAssert in this case?
	}
}

func (mb *MechanismBase) ZapRequired() bool {
	return len(mb.Options.ZapDomain) != 0
}
