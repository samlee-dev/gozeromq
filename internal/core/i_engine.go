package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// IEngineErrorReason is the reason an engine reports an error.
type IEngineErrorReason int

const (
	IEngineProtocolError IEngineErrorReason = iota
	IEngineConnectionError
	IEngineTimeoutError
)

// IEngine is the interface to be implemented by various engines.
type IEngine interface {
	//  Indicate if the engine has an handshake stage. If engine has handshake
	//  stage, engine must call session.EngineReady when the handshake is
	//  complete.
	HasHandshakeStage() bool

	//  Plug the engine to the session.
	Plug(ioThread *IoThread, session *SessionBase)

	//  Terminate and deallocate the engine. Note that 'detached'
	//  events are not fired on termination.
	Terminate()

	//  This method is called by the session to signalise that more
	//  messages can be written to the pipe.
	//  Returns false if the engine was deleted due to an error.
	//  TODO it is probably better to change the design such that the engine
	//  does not delete itself
	RestartInput() bool

	//  This method is called by the session to signalise that there
	//  are messages to send available.
	RestartOutput()

	ZapMsgAvailable()

	Endpoint() *base.EndpointUriPair
}
