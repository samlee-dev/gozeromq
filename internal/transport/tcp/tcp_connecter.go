package tcp

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
	"github.com/samlee-dev/gozeromq/internal/transport"
)

// TcpConnecterConnectTimerId is the ID of the timer used to check the
// connect timeout, must be different from
// transport.StreamConnecterBaseReconnectTimerId.
const TcpConnecterConnectTimerId = 2

// TcpConnecter connects to a tcp endpoint.
type TcpConnecter struct {
	transport.StreamConnecterBase

	//  True iff a timer has been started.
	connectTimerStarted bool
}

// NewTcpConnecter: if 'delayedStart' is true connecter first waits for a
// while, then starts connection process.
func NewTcpConnecter(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, delayedStart bool) *TcpConnecter {
	tc := &TcpConnecter{}
	tc.CtorTcpConnecter(ioThread, session, options, addr, delayedStart)
	return tc
}

func (tc *TcpConnecter) CtorTcpConnecter(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, delayedStart bool) {
	tc.StreamConnecterBase.CtorStreamConnecterBase(ioThread, session, options, addr, delayedStart)
	tc.SetVirtualStreamConnecterBase(tc)
	tc.connectTimerStarted = false

	base.ZmqAssert(tc.Addr.Protocol == core.ProtocolNameTcp)
}

func (tc *TcpConnecter) Delete() {
	base.ZmqAssert(!tc.connectTimerStarted)

	tc.StreamConnecterBase.Delete()
}

//  Handlers for incoming commands.

func (tc *TcpConnecter) ProcessTerm(linger int) {
	if tc.connectTimerStarted {
		tc.CancelTimer(TcpConnecterConnectTimerId)
		tc.connectTimerStarted = false
	}

	tc.StreamConnecterBase.ProcessTerm(linger)
}

//  Handlers for I/O events.

func (tc *TcpConnecter) OutEvent() {
	if tc.connectTimerStarted {
		tc.CancelTimer(TcpConnecterConnectTimerId)
		tc.connectTimerStarted = false
	}

	//  TODO this is still very similar to IpcConnecter, maybe the
	//  differences can be factored out

	tc.RmHandle()

	fd, err := tc.Connect()

	if fd == base.RetiredFd &&
		((tc.Options.ReconnectStop&base.ZMQ_RECONNECT_STOP_CONN_REFUSED != 0) &&
			err == base.ECONNREFUSED) {
		tc.SendConnFailed(tc.Session)
		tc.Close()
		tc.Terminate()
		return
	}

	//  Handle the error condition by attempt to reconnect.
	if fd == base.RetiredFd || !tc.TuneSocket(fd) {
		tc.Close()
		tc.AddReconnectTimer()
		return
	}

	tc.VStreamConnecterBase.CreateEngine(fd, core.GetSocketNameTcp(fd, core.SocketEndLocal))
}

func (tc *TcpConnecter) TimerEvent(id int) {
	if id == TcpConnecterConnectTimerId {
		tc.connectTimerStarted = false
		tc.RmHandle()
		tc.Close()
		tc.AddReconnectTimer()
	} else {
		tc.StreamConnecterBase.TimerEvent(id)
	}
}

// StartConnecting is the internal function to start the actual connection
// establishment.
func (tc *TcpConnecter) StartConnecting() {
	//  Open the connecting socket.
	err := tc.Open()

	//  Connect may succeed in synchronous manner.
	if err == nil {
		tc.Handle = tc.AddFd(tc.S)
		tc.VPollEvents.OutEvent()
	} else if err == base.EINPROGRESS {
		//  Connection establishment may be delayed. Poll for its completion.
		tc.Handle = tc.AddFd(tc.S)
		tc.SetPollout(tc.Handle)
		endpointPair := base.MakeUnconnectedConnectEndpointPair(tc.Endpoint)
		tc.Socket.EventConnectDelayed(&endpointPair, err)

		//  add userspace connect timeout
		tc.AddConnectTimer()
	} else {
		//  Handle any other error condition by eventual reconnect.
		if tc.S != base.RetiredFd {
			tc.Close()
		}
		tc.AddReconnectTimer()
	}
}

// AddConnectTimer is the internal function to add a connect timer
func (tc *TcpConnecter) AddConnectTimer() {
	if tc.Options.ConnectTimeout > 0 {
		tc.AddTimer(tc.Options.ConnectTimeout, TcpConnecterConnectTimerId)
		tc.connectTimerStarted = true
	}
}

// Open opens TCP connecting socket. Returns an error in case of error,
// nil if connect was successful immediately. Returns EINPROGRESS
// if async connect was launched.
func (tc *TcpConnecter) Open() error {
	base.ZmqAssert(tc.S == base.RetiredFd)

	//  Resolve the address
	if tc.Addr.Resolved.TcpAddr != nil {
		tc.Addr.Resolved.TcpAddr = nil
	}

	tc.Addr.Resolved.TcpAddr = ip.NewTcpAddress()
	var err error
	tc.S, err = core.TcpOpenSocket(tc.Addr.Address, &tc.Options, false, true,
		tc.Addr.Resolved.TcpAddr)
	if tc.S == base.RetiredFd {
		//  TODO we should emit some event in this case!

		tc.Addr.Resolved.TcpAddr = nil
		return err
	}
	base.ZmqAssert(tc.Addr.Resolved.TcpAddr != nil)

	// Set the socket to non-blocking mode so that we get async connect().
	base.UnblockSocket(tc.S)

	tcpAddr := tc.Addr.Resolved.TcpAddr

	// Set a source address for conversations
	if tcpAddr.HasSrcAddr() {
		//  Allow reusing of the address, to connect to different servers
		//  using the same source port on the client.
		flag := 1
		err = sys.SetsockoptInt(tc.S, sys.SOL_SOCKET, sys.SO_REUSEADDR, flag)
		base.NoError(err)

		err = sys.Bind(tc.S, tcpAddr.SrcAddr())
		if err != nil {
			return err
		}
	}

	//  Connect to the remote peer.
	err = sys.Connect(tc.S, tcpAddr.Addr())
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
func (tc *TcpConnecter) Connect() (base.Fd, error) {
	//  Async connect has finished. Check whether an error occurred
	soErr, e := sys.GetsockoptInt(tc.S, sys.SOL_SOCKET, sys.SO_ERROR)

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
	result := tc.S
	tc.S = base.RetiredFd
	return result, nil
}

// TuneSocket tunes a connected socket.
func (tc *TcpConnecter) TuneSocket(fd base.Fd) bool {
	errSocket := core.TuneTcpSocket(fd)
	errKeepalives := core.TuneTcpKeepalives(
		fd, tc.Options.TcpKeepalive, tc.Options.TcpKeepaliveCnt,
		tc.Options.TcpKeepaliveIdle, tc.Options.TcpKeepaliveIntvl)
	errMaxrt := core.TuneTcpMaxrt(fd, tc.Options.TcpMaxrt)
	return errSocket == nil && errKeepalives == nil && errMaxrt == nil
}

// init registers the connecter with SessionBase.StartConnecting (see
// RegisterConnecter).
func init() {
	core.RegisterConnecter(core.ProtocolNameTcp, func(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, delayedStart bool) *core.Own {
		return &NewTcpConnecter(ioThread, session, options, addr, delayedStart).Own
	})
}
