package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// CommandType identifies the kind of a Command.
type CommandType int

const (
	CommandStop CommandType = iota
	CommandPlug
	CommandOwn
	CommandAttach
	CommandBind
	CommandActivateRead
	CommandActivateWrite
	CommandHiccup
	CommandPipeTerm
	CommandPipeTermAck
	CommandPipeHwm
	CommandTermReq
	CommandTerm
	CommandTermAck
	CommandTermEndpoint
	CommandReap
	CommandReaped
	CommandInprocConnected
	CommandConnFailed
	CommandPipePeerStats
	CommandPipeStatsPublish
	CommandDone
)

// CommandArgs holds the arguments of a Command. Only the member matching the
// command type is used.
type CommandArgs struct {
	//  Sent to socket to let it know about the newly created object.
	own struct {
		object *Own
	}

	//  Attach the engine to the session. If engine is nil, it informs session
	//  that the connection have failed.
	attach struct {
		engine IEngine
	}

	//  Sent from session to socket to establish pipe(s) between them. Caller
	//  have used IncSeqnum beforehand sending the command.
	bind struct {
		pipe *Pipe
	}

	//  Sent by pipe reader to inform pipe writer about how many
	//  messages it has read so far.
	activateWrite struct {
		msgsRead uint64
	}

	//  Sent by pipe reader to writer after creating a new inpipe.
	hiccup struct {
		pipe base.YpipeBase[Msg]
	}

	//  Sent by one of pipe to another part for modify hwm
	pipeHwm struct {
		inhwm  int
		outhwm int
	}

	//  Sent by I/O object ot the socket to request the shutdown of
	//  the I/O object.
	termReq struct {
		object *Own
	}

	//  Sent by socket to I/O object to start its shutdown.
	term struct {
		linger int
	}

	//  Sent by SessionBase (I/O thread) to socket (application thread) to ask
	//  to disconnect the endpoint.
	termEndpoint struct {
		endpoint *string
	}

	//  Transfers the ownership of the closed socket
	//  to the reaper thread.
	reap struct {
		socket *SocketBase
	}

	//  Send application-side pipe count and ask to send monitor event
	pipePeerStats struct {
		queueCount   uint64
		socketBase   *Own
		endpointPair *base.EndpointUriPair
	}

	//  Collate application thread and I/O thread pipe counts and endpoints
	//  and send as event
	pipeStatsPublish struct {
		outboundQueueCount uint64
		inboundQueueCount  uint64
		endpointPair       *base.EndpointUriPair
	}
}

// Command is a command sent between threads.
type Command struct {
	//  Object to process the command.
	destination *Object

	type_ CommandType

	args CommandArgs
}
