package ws

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	zmqengine "github.com/samlee-dev/gozeromq/internal/engine"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
	"github.com/samlee-dev/gozeromq/internal/transport"
)

// WsConnecterConnectTimerId is the ID of the timer used to check the
// connect timeout, must be different from
// transport.StreamConnecterBaseReconnectTimerId.
const WsConnecterConnectTimerId = 2

// WsConnecter connects to a ws or wss (WebSocket) endpoint.
type WsConnecter struct {
	transport.StreamConnecterBase

	//  True iff a timer has been started.
	connectTimerStarted bool

	wss      bool
	hostname string
}

// NewWsConnecter: if 'delayedStart' is true connecter first waits for a
// while, then starts connection process.
func NewWsConnecter(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, delayedStart bool, wss bool, tlsHostname string) *WsConnecter {
	wc := &WsConnecter{}
	wc.CtorWsConnecter(ioThread, session, options, addr, delayedStart, wss, tlsHostname)
	return wc
}

func (wc *WsConnecter) CtorWsConnecter(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, delayedStart bool, wss bool, tlsHostname string) {
	wc.StreamConnecterBase.CtorStreamConnecterBase(ioThread, session, options, addr, delayedStart)
	wc.SetVirtualStreamConnecterBase(wc)
	wc.connectTimerStarted = false
	wc.wss = wss
	wc.hostname = tlsHostname
}

func (wc *WsConnecter) Delete() {
	base.ZmqAssert(!wc.connectTimerStarted)

	wc.StreamConnecterBase.Delete()
}

//  Handlers for incoming commands.

func (wc *WsConnecter) ProcessTerm(linger int) {
	if wc.connectTimerStarted {
		wc.CancelTimer(WsConnecterConnectTimerId)
		wc.connectTimerStarted = false
	}

	wc.StreamConnecterBase.ProcessTerm(linger)
}

//  Handlers for I/O events.

func (wc *WsConnecter) OutEvent() {
	if wc.connectTimerStarted {
		wc.CancelTimer(WsConnecterConnectTimerId)
		wc.connectTimerStarted = false
	}

	//  TODO this is still very similar to IpcConnecter, maybe the
	//  differences can be factored out

	wc.RmHandle()

	fd, _ := wc.Connect()

	//  Handle the error condition by attempt to reconnect.
	if fd == base.RetiredFd || !wc.TuneSocket(fd) {
		wc.Close()
		wc.AddReconnectTimer()
		return
	}

	if wc.wss {
		wc.VStreamConnecterBase.CreateEngine(fd, core.GetSocketNameWss(fd, core.SocketEndLocal))
	} else {
		wc.VStreamConnecterBase.CreateEngine(fd, core.GetSocketNameWs(fd, core.SocketEndLocal))
	}
}

func (wc *WsConnecter) TimerEvent(id int) {
	if id == WsConnecterConnectTimerId {
		wc.connectTimerStarted = false
		wc.RmHandle()
		wc.Close()
		wc.AddReconnectTimer()
	} else {
		wc.StreamConnecterBase.TimerEvent(id)
	}
}

// StartConnecting is the internal function to start the actual connection
// establishment.
func (wc *WsConnecter) StartConnecting() {
	//  Open the connecting socket.
	err := wc.Open()

	//  Connect may succeed in synchronous manner.
	if err == nil {
		wc.Handle = wc.AddFd(wc.S)
		wc.VPollEvents.OutEvent()
	} else if err == base.EINPROGRESS {
		//  Connection establishment may be delayed. Poll for its completion.
		wc.Handle = wc.AddFd(wc.S)
		wc.SetPollout(wc.Handle)
		endpointPair := base.MakeUnconnectedConnectEndpointPair(wc.Endpoint)
		wc.Socket.EventConnectDelayed(&endpointPair, err)

		//  add userspace connect timeout
		wc.AddConnectTimer()
	} else {
		//  Handle any other error condition by eventual reconnect.
		if wc.S != base.RetiredFd {
			wc.Close()
		}
		wc.AddReconnectTimer()
	}
}

// AddConnectTimer is the internal function to add a connect timer
func (wc *WsConnecter) AddConnectTimer() {
	if wc.Options.ConnectTimeout > 0 {
		wc.AddTimer(wc.Options.ConnectTimeout, WsConnecterConnectTimerId)
		wc.connectTimerStarted = true
	}
}

// Open opens TCP connecting socket. Returns an error in case of error,
// nil if connect was successful immediately. Returns EINPROGRESS
// if async connect was launched.
func (wc *WsConnecter) Open() error {
	base.ZmqAssert(wc.S == base.RetiredFd)

	var tcpAddr ip.TcpAddress
	tcpAddr.CtorTcpAddress()
	var err error
	wc.S, err = core.TcpOpenSocket(wc.Addr.Address, &wc.Options, false, true, &tcpAddr)
	if wc.S == base.RetiredFd {
		return err
	}

	// Set the socket to non-blocking mode so that we get async connect().
	base.UnblockSocket(wc.S)

	//  Connect to the remote peer.
	err = sys.Connect(wc.S, tcpAddr.Addr())

	//  Connect was successful immediately.
	if err == nil {
		return nil
	}

	//  Translate error codes indicating asynchronous connect has been
	//  launched to a uniform EINPROGRESS.
	if err == base.EINTR {
		err = base.EINPROGRESS
	}

	return err
}

// Connect gets the file descriptor of newly created connection. Returns
// RetiredFd if the connection was unsuccessful.
func (wc *WsConnecter) Connect() (base.Fd, error) {
	//  Async connect has finished. Check whether an error occurred
	soErr, e := sys.GetsockoptInt(wc.S, sys.SOL_SOCKET, sys.SO_ERROR)

	//  Assert if the error was caused by 0MQ bug.
	//  Networking problems are OK. No need to assert.

	//  Following code should handle both Berkeley-derived socket
	//  implementations and Solaris.
	var err error
	if e != nil {
		err = e
	} else if soErr != 0 {
		err = sys.SocketError(soErr)
	}
	if err != nil {
		base.ErrnoAssert(err != base.EBADF && err != base.ENOPROTOOPT &&
			err != base.ENOTSOCK && err != base.ENOBUFS, err)
		return base.RetiredFd, err
	}

	//  Return the newly connected socket.
	result := wc.S
	wc.S = base.RetiredFd
	return result, nil
}

// TuneSocket tunes a connected socket.
func (wc *WsConnecter) TuneSocket(fd base.Fd) bool {
	errSocket := core.TuneTcpSocket(fd)
	errMaxrt := core.TuneTcpMaxrt(fd, wc.Options.TcpMaxrt)
	return errSocket == nil && errMaxrt == nil
}

func (wc *WsConnecter) CreateEngine(fd base.Fd, localAddress string) {
	endpointPair := base.NewEndpointUriPair(localAddress, wc.Endpoint,
		base.EndpointTypeConnect)

	//  Create the engine object for this connection.
	var engine core.IEngine
	if wc.wss {
		wssEngine, err := NewWssEngine(fd, &wc.Options, &endpointPair,
			wc.Addr.Resolved.WsAddr, true, nil, wc.hostname)
		if err != nil {
			//  The socketpair of the TLS bridge could not be made (the
			//  descriptor is closed). Try again later, as after a failed
			//  connect.
			wc.AddReconnectTimer()
			return
		}
		engine = wssEngine
	} else {
		engine = zmqengine.NewWsEngine(fd, &wc.Options, &endpointPair,
			wc.Addr.Resolved.WsAddr, true)
	}

	//  Attach the engine to the corresponding session object.
	wc.SendAttach(wc.Session, engine, true)

	//  Shut the connecter down.
	wc.Terminate()

	wc.Socket.EventConnected(&endpointPair, fd)
}

// init registers the connecter with SessionBase.StartConnecting (see
// RegisterWsConnecter).
func init() {
	core.RegisterWsConnecter(func(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, delayedStart bool, wss bool, tlsHostname string) *core.Own {
		return &NewWsConnecter(ioThread, session, options, addr, delayedStart, wss, tlsHostname).Own
	})
}
