package transport

import (
	"math"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	zmqengine "github.com/samlee-dev/gozeromq/internal/engine"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// IStreamConnecterBase holds the methods of a stream connecter that the
// transport-specific connecters implement.
type IStreamConnecterBase interface {
	core.IOwn
	core.IPollEvents

	//  Internal function to create the engine after connection was established.
	CreateEngine(fd base.Fd, localAddress string)

	StartConnecting()
}

// StreamConnecterBaseReconnectTimerId is the ID of the timer used to delay
// the reconnection.
const StreamConnecterBaseReconnectTimerId = 1

// StreamConnecterBase is the part common to the stream-oriented connecters
// (tcp, ipc, ws...).
type StreamConnecterBase struct {
	core.Own
	core.IoObject

	//  The most derived object; virtual methods are called through it.
	VStreamConnecterBase IStreamConnecterBase

	//  Address to connect to. Owned by the SessionBase.
	//  It is non-const since some parts may change during opening.
	Addr *core.Address

	//  Underlying socket.
	S base.Fd

	//  Handle corresponding to the listening socket, if file descriptor is
	//  registered with the poller, or nil.
	Handle core.IoObjectHandle

	// String representation of endpoint to connect to
	Endpoint string

	// Socket
	Socket *core.SocketBase

	//  If true, connecter is waiting a while before trying to connect.
	delayedStart bool

	//  True iff a timer has been started.
	reconnectTimerStarted bool

	//  Current reconnect ivl, updated for backoff strategy
	currentReconnectIvl int

	//  Reference to the session we belong to.
	Session *core.SessionBase
}

// SetVirtualStreamConnecterBase records the most derived object.
func (scb *StreamConnecterBase) SetVirtualStreamConnecterBase(v IStreamConnecterBase) {
	scb.VStreamConnecterBase = v
	scb.Own.SetVirtualOwn(v)
	scb.IoObject.SetVirtualIoObject(v)
}

// CtorStreamConnecterBase: if 'delayedStart' is true connecter first waits
// for a while, then starts connection process.
func (scb *StreamConnecterBase) CtorStreamConnecterBase(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, delayedStart bool) {
	scb.Own.CtorOwnIoThread(ioThread, options)
	scb.IoObject.CtorIoObject(ioThread)
	scb.Addr = addr
	scb.S = base.RetiredFd
	scb.Handle = nil
	scb.Socket = session.Socket()
	scb.delayedStart = delayedStart
	scb.reconnectTimerStarted = false
	scb.currentReconnectIvl = -1
	scb.Session = session

	base.ZmqAssert(scb.Addr != nil)
	scb.Endpoint, _ = scb.Addr.ToString()
	// TODO the return value is unused! what if it fails? if this is impossible
	// or does not matter, change such that endpoint in initialized using an
	// initializer, and make endpoint const
}

func (scb *StreamConnecterBase) Delete() {
	base.ZmqAssert(!scb.reconnectTimerStarted)
	base.ZmqAssert(scb.Handle == nil)
	base.ZmqAssert(scb.S == base.RetiredFd)

	scb.IoObject.Delete()
	scb.Own.Delete()
}

//  Handlers for incoming commands.

func (scb *StreamConnecterBase) ProcessPlug() {
	if scb.delayedStart {
		scb.AddReconnectTimer()
	} else {
		scb.VStreamConnecterBase.StartConnecting()
	}
}

func (scb *StreamConnecterBase) ProcessTerm(linger int) {
	if scb.reconnectTimerStarted {
		scb.CancelTimer(StreamConnecterBaseReconnectTimerId)
		scb.reconnectTimerStarted = false
	}

	if scb.Handle != nil {
		scb.RmHandle()
	}

	if scb.S != base.RetiredFd {
		scb.Close()
	}

	scb.Own.ProcessTerm(linger)
}

// AddReconnectTimer is the internal function to add a reconnect timer
func (scb *StreamConnecterBase) AddReconnectTimer() {
	if scb.Options.ReconnectIvl > 0 {
		interval := scb.GetNewReconnectIvl()
		scb.AddTimer(interval, StreamConnecterBaseReconnectTimerId)
		endpointPair := base.MakeUnconnectedConnectEndpointPair(scb.Endpoint)
		scb.Socket.EventConnectRetried(&endpointPair, interval)
		scb.reconnectTimerStarted = true
	}
}

// GetNewReconnectIvl is the internal function to return a reconnect backoff
// delay.
// Will modify the currentReconnectIvl used for next call
// Returns the currently used interval
func (scb *StreamConnecterBase) GetNewReconnectIvl() int {
	if scb.Options.ReconnectIvlMax > 0 {
		candidateInterval := 0
		if scb.currentReconnectIvl == -1 {
			candidateInterval = scb.Options.ReconnectIvl
		} else if scb.currentReconnectIvl > math.MaxInt32/2 {
			candidateInterval = math.MaxInt32
		} else {
			candidateInterval = scb.currentReconnectIvl * 2
		}

		if candidateInterval > scb.Options.ReconnectIvlMax {
			scb.currentReconnectIvl = scb.Options.ReconnectIvlMax
		} else {
			scb.currentReconnectIvl = candidateInterval
		}
		return scb.currentReconnectIvl
	} else {
		if scb.currentReconnectIvl == -1 {
			scb.currentReconnectIvl = scb.Options.ReconnectIvl
		}
		//  The new interval is the base interval + random value.
		randomJitter := int(base.GenerateRandom() % uint32(scb.Options.ReconnectIvl))
		var interval int
		if scb.currentReconnectIvl < math.MaxInt32-randomJitter {
			interval = scb.currentReconnectIvl + randomJitter
		} else {
			interval = math.MaxInt32
		}
		return interval
	}
}

// RmHandle removes the handle from the poller.
func (scb *StreamConnecterBase) RmHandle() {
	scb.RmFd(scb.Handle)
	scb.Handle = nil
}

// Close closes the connecting socket.
func (scb *StreamConnecterBase) Close() {
	// TODO before, this was an assertion for S != RetiredFd, but this does not match usage of close
	if scb.S != base.RetiredFd {
		err := sys.Close(scb.S)
		base.NoError(err)
		endpointPair := base.MakeUnconnectedConnectEndpointPair(scb.Endpoint)
		scb.Socket.EventClosed(&endpointPair, scb.S)
		scb.S = base.RetiredFd
	}
}

//  Handlers for I/O events.

func (scb *StreamConnecterBase) InEvent() {
	//  We are not polling for incoming data, so we are actually called
	//  because of error here. However, we can get error on out event as well
	//  on some platforms, so we'll simply handle both events in the same way.
	scb.VPollEvents.OutEvent()
}

// CreateEngine is the internal function to create the engine after
// connection was established.
func (scb *StreamConnecterBase) CreateEngine(fd base.Fd, localAddress string) {
	endpointPair := base.NewEndpointUriPair(localAddress, scb.Endpoint,
		base.EndpointTypeConnect)

	//  Create the engine object for this connection.
	var engine core.IEngine
	if scb.Options.RawSocket {
		engine = zmqengine.NewRawEngine(fd, &scb.Options, &endpointPair)
	} else {
		engine = zmqengine.NewZmtpEngine(fd, &scb.Options, &endpointPair)
	}

	//  Attach the engine to the corresponding session object.
	scb.SendAttach(scb.Session, engine, true)

	//  Shut the connecter down.
	scb.Terminate()

	scb.Socket.EventConnected(&endpointPair, fd)
}

func (scb *StreamConnecterBase) TimerEvent(id int) {
	base.ZmqAssert(id == StreamConnecterBaseReconnectTimerId)
	scb.reconnectTimerStarted = false
	scb.VStreamConnecterBase.StartConnecting()
}
