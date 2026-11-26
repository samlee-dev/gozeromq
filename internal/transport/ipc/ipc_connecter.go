package ipc

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/sys"
	"github.com/samlee-dev/gozeromq/internal/transport"
)

// IpcConnecter connects to an ipc (UNIX domain socket) endpoint.
type IpcConnecter struct {
	transport.StreamConnecterBase
}

// NewIpcConnecter: if 'delayedStart' is true connecter first waits for a
// while, then starts connection process.
func NewIpcConnecter(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, delayedStart bool) *IpcConnecter {
	ic := &IpcConnecter{}
	ic.CtorIpcConnecter(ioThread, session, options, addr, delayedStart)
	return ic
}

func (ic *IpcConnecter) CtorIpcConnecter(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, delayedStart bool) {
	ic.StreamConnecterBase.CtorStreamConnecterBase(ioThread, session, options, addr, delayedStart)
	ic.SetVirtualStreamConnecterBase(ic)

	base.ZmqAssert(ic.Addr.Protocol == core.ProtocolNameIpc)
}

//  Handlers for I/O events.

func (ic *IpcConnecter) OutEvent() {
	fd, _ := ic.Connect()
	ic.RmHandle()

	//  Handle the error condition by attempt to reconnect.
	if fd == base.RetiredFd {
		ic.Close()
		ic.AddReconnectTimer()
		return
	}

	ic.VStreamConnecterBase.CreateEngine(fd, core.GetSocketNameIpc(fd, core.SocketEndLocal))
}

// StartConnecting is the internal function to start the actual connection
// establishment.
func (ic *IpcConnecter) StartConnecting() {
	//  Open the connecting socket.
	err := ic.Open()

	//  Connect may succeed in synchronous manner.
	if err == nil {
		ic.Handle = ic.AddFd(ic.S)
		ic.VPollEvents.OutEvent()
	} else if err == base.EINPROGRESS {
		//  Connection establishment may be delayed. Poll for its completion.
		ic.Handle = ic.AddFd(ic.S)
		ic.SetPollout(ic.Handle)
		endpointPair := base.MakeUnconnectedConnectEndpointPair(ic.Endpoint)
		ic.Socket.EventConnectDelayed(&endpointPair, err)

		// TODO, TcpConnecter adds a connect timer in this case; maybe this
		// should be done here as well (and then this could be pulled up to
		// StreamConnecterBase).
	} else if (ic.Options.ReconnectStop&base.ZMQ_RECONNECT_STOP_AFTER_DISCONNECT != 0) &&
		err == base.ECONNREFUSED && ic.Socket.IsDisconnected() {
		//stop connecting after called zmq_disconnect
		if ic.S != base.RetiredFd {
			ic.Close()
		}
	} else {
		//  Handle any other error condition by eventual reconnect.
		if ic.S != base.RetiredFd {
			ic.Close()
		}
		ic.AddReconnectTimer()
	}
}

// Open opens IPC connecting socket. Returns an error in case of error,
// nil if connect was successful immediately. Returns EINPROGRESS
// if async connect was launched.
func (ic *IpcConnecter) Open() error {
	base.ZmqAssert(ic.S == base.RetiredFd)

	//  Create the socket.
	var err error
	ic.S, err = core.OpenSocket(sys.AF_UNIX, sys.SOCK_STREAM, 0)
	if ic.S == base.RetiredFd {
		return err
	}

	//  Set the non-blocking flag.
	base.UnblockSocket(ic.S)

	//  Connect to the remote peer.
	err = sys.Connect(ic.S, ic.Addr.Resolved.IpcAddr.Addr())

	//  Connect was successful immediately.
	if err == nil {
		return nil
	}

	//  Translate other error codes indicating asynchronous connect has been
	//  launched to a uniform EINPROGRESS.
	if err == base.EINTR {
		err = base.EINPROGRESS
	}

	//  Forward the error.
	return err
}

// Connect gets the file descriptor of newly created connection. Returns
// RetiredFd if the connection was unsuccessful.
func (ic *IpcConnecter) Connect() (base.Fd, error) {
	//  Following code should handle both Berkeley-derived socket
	//  implementations and Solaris.
	soErr, e := sys.GetsockoptInt(ic.S, sys.SOL_SOCKET, sys.SO_ERROR)
	var err error
	if e != nil {
		if e != base.ENOPROTOOPT {
			err = e
		}
	} else if soErr != 0 {
		err = sys.SocketError(soErr)
	}
	if err != nil {
		//  Assert if the error was caused by 0MQ bug.
		//  Networking problems are OK. No need to assert.
		base.ErrnoAssert(err == base.ECONNREFUSED || err == base.ECONNRESET ||
			err == base.ETIMEDOUT || err == base.EHOSTUNREACH ||
			err == base.ENETUNREACH || err == base.ENETDOWN, err)

		return base.RetiredFd, err
	}

	result := ic.S
	ic.S = base.RetiredFd
	return result, nil
}

// init registers the connecter with SessionBase.StartConnecting (see
// RegisterConnecter).
func init() {
	core.RegisterConnecter(core.ProtocolNameIpc, func(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, delayedStart bool) *core.Own {
		return &NewIpcConnecter(ioThread, session, options, addr, delayedStart).Own
	})
}
