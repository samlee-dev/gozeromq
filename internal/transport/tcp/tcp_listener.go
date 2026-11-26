package tcp

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
	"github.com/samlee-dev/gozeromq/internal/transport"
	"runtime"
)

// TcpListener listens for and accepts tcp connections.
type TcpListener struct {
	transport.StreamListenerBase

	//  Address to listen on.
	address ip.TcpAddress
}

func NewTcpListener(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options) *TcpListener {
	tl := &TcpListener{}
	tl.CtorTcpListener(ioThread, socket, options)
	return tl
}

func (tl *TcpListener) CtorTcpListener(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options) {
	tl.StreamListenerBase.CtorStreamListenerBase(ioThread, socket, options)
	tl.SetVirtualStreamListenerBase(tl)
	tl.address.CtorTcpAddress()
}

//  Handlers for I/O events.

func (tl *TcpListener) InEvent() {
	fd, err := tl.Accept()

	//  If connection was reset by the peer in the meantime, just ignore it.
	//  TODO: Handle specific errors like ENFILE/EMFILE etc.
	if fd == base.RetiredFd {
		endpointPair := base.MakeUnconnectedBindEndpointPair(tl.Endpoint)
		tl.Socket.EventAcceptFailed(&endpointPair, err)
		return
	}

	//  All three are tried; err is the error of the last call that failed.
	err = core.TuneTcpSocket(fd)
	failed := err != nil
	if errKeepalives := core.TuneTcpKeepalives(
		fd, tl.Options.TcpKeepalive, tl.Options.TcpKeepaliveCnt,
		tl.Options.TcpKeepaliveIdle, tl.Options.TcpKeepaliveIntvl); errKeepalives != nil {
		failed = true
		err = errKeepalives
	}
	if errMaxrt := core.TuneTcpMaxrt(fd, tl.Options.TcpMaxrt); errMaxrt != nil {
		failed = true
		err = errMaxrt
	}
	if failed {
		endpointPair := base.MakeUnconnectedBindEndpointPair(tl.Endpoint)
		tl.Socket.EventAcceptFailed(&endpointPair, err)
		return
	}

	//  Create the engine object for this connection.
	tl.VStreamListenerBase.CreateEngine(fd)
}

func (tl *TcpListener) SocketName(fd base.Fd, socketEnd core.SocketEnd) string {
	return core.GetSocketNameTcp(fd, socketEnd)
}

func (tl *TcpListener) CreateSocket(addr string) error {
	var err error
	var flag int

	tl.S, err = core.TcpOpenSocket(addr, &tl.Options, true, true, &tl.address)
	if tl.S == base.RetiredFd {
		return err
	}

	//  TODO why is this only done for the listener?
	core.MakeSocketNoninheritable(tl.S)

	//  Allow reusing of the address.
	flag = 1
	err = sys.SetsockoptInt(tl.S, sys.SOL_SOCKET, sys.SO_REUSEADDR, flag)
	base.NoError(err)

	//  Bind the socket to the network interface and port.
	err = sys.Bind(tl.S, tl.address.Addr())
	if err != nil {
		goto error
	}

	//  Listen for incoming connections.
	err = sys.Listen(tl.S, tl.Options.Backlog)
	if err != nil {
		goto error
	}

	return nil

error:
	tl.VStreamListenerBase.Close()
	return err
}

// SetLocalAddress sets address to listen on.
func (tl *TcpListener) SetLocalAddress(addr string) error {
	if tl.Options.UseFd != -1 {
		//  in this case, the addr passed is not used and ignored, since the
		//  socket was already created by the application
		tl.S = base.Fd(tl.Options.UseFd)
	} else {
		if err := tl.CreateSocket(addr); err != nil {
			return err
		}
	}

	tl.Endpoint = tl.VStreamListenerBase.SocketName(tl.S, core.SocketEndLocal)

	endpointPair := base.MakeUnconnectedBindEndpointPair(tl.Endpoint)
	tl.Socket.EventListening(&endpointPair, tl.S)
	return nil
}

// Accept accepts the new connection. Returns the file descriptor of the
// newly created connection. The function may return RetiredFd
// if the connection was dropped while waiting in the listen backlog
// or was denied because of accept filters.
//
// When the connection is dropped after a successful accept (accept filters,
// SO_NOSIGPIPE) the error is nil.
func (tl *TcpListener) Accept() (base.Fd, error) {
	//  The situation where connection cannot be accepted due to insufficient
	//  resources is considered valid and treated by ignoring the connection.
	//  Accept one connection and deal with different failure modes.
	base.ZmqAssert(tl.S != base.RetiredFd)

	sock, ss, err := sys.Accept(tl.S)
	if err != nil {
		sock = base.RetiredFd
	}

	if sock == base.RetiredFd {
		//  Windows also reports a connection reset before it was accepted
		//  (WSAECONNRESET).
		base.ErrnoAssert(err == base.EAGAIN || err == base.EWOULDBLOCK || err == base.EINTR ||
			err == base.ECONNABORTED || err == base.EPROTO ||
			err == base.ENOBUFS || err == base.ENOMEM || err == base.EMFILE ||
			err == base.ENFILE ||
			(runtime.GOOS == "windows" && err == base.ECONNRESET), err)
		return base.RetiredFd, err
	}

	core.MakeSocketNoninheritable(sock)

	if len(tl.Options.TcpAcceptFilters) != 0 {
		matched := false
		for i, size := 0, len(tl.Options.TcpAcceptFilters); i != size; i++ {
			if tl.Options.TcpAcceptFilters[i].MatchAddress(ss) {
				matched = true
				break
			}
		}
		if !matched {
			err := sys.Close(sock)
			base.NoError(err)
			return base.RetiredFd, nil
		}
	}

	if core.SetNosigpipe(sock) != 0 {
		err := sys.Close(sock)
		base.NoError(err)
		return base.RetiredFd, nil
	}

	// Set the IP Type-Of-Service priority for this client socket
	if tl.Options.Tos != 0 {
		core.SetIpTypeOfService(sock, tl.Options.Tos)
	}

	// Set the protocol-defined priority for this client socket
	if tl.Options.Priority != 0 {
		core.SetSocketPriority(sock, tl.Options.Priority)
	}

	return sock, nil
}

// init registers the listener with bind (see RegisterListener).
func init() {
	core.RegisterListener(core.ProtocolNameTcp, func(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options) core.IListener {
		return NewTcpListener(ioThread, socket, options)
	})
}
