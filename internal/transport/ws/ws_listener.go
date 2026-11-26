package ws

import (
	"crypto/tls"
	"runtime"
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	zmqengine "github.com/samlee-dev/gozeromq/internal/engine"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
	"github.com/samlee-dev/gozeromq/internal/transport"
)

// WsListener listens for and accepts ws and wss (WebSocket) connections.
type WsListener struct {
	transport.StreamListenerBase

	//  Address to listen on.
	address ip.WsAddress

	wss bool

	//  The server certificate and key (wss), for crypto/tls.
	tlsCred *tls.Certificate
}

func NewWsListener(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options, wss bool) *WsListener {
	wl := &WsListener{}
	wl.CtorWsListener(ioThread, socket, options, wss)
	return wl
}

func (wl *WsListener) CtorWsListener(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options, wss bool) {
	wl.StreamListenerBase.CtorStreamListenerBase(ioThread, socket, options)
	wl.SetVirtualStreamListenerBase(wl)
	wl.address.CtorWsAddress()
	wl.wss = wss

	if wl.wss {
		//  A certificate and key that cannot be loaded are a fatal error.
		cert, err := tls.X509KeyPair([]byte(options.WssCertPem), []byte(options.WssKeyPem))
		base.ZmqAssert(err == nil)
		wl.tlsCred = &cert
	}
}

func (wl *WsListener) Delete() {
	wl.tlsCred = nil

	wl.StreamListenerBase.Delete()
}

//  Handlers for I/O events.

func (wl *WsListener) InEvent() {
	fd, err := wl.Accept()

	//  If connection was reset by the peer in the meantime, just ignore it.
	//  TODO: Handle specific errors like ENFILE/EMFILE etc.
	if fd == base.RetiredFd {
		endpointPair := base.MakeUnconnectedBindEndpointPair(wl.Endpoint)
		wl.Socket.EventAcceptFailed(&endpointPair, err)
		return
	}

	//  Both are tried; err is the error of the last call that failed.
	err = core.TuneTcpSocket(fd)
	failed := err != nil
	if errMaxrt := core.TuneTcpMaxrt(fd, wl.Options.TcpMaxrt); errMaxrt != nil {
		failed = true
		err = errMaxrt
	}
	if failed {
		endpointPair := base.MakeUnconnectedBindEndpointPair(wl.Endpoint)
		wl.Socket.EventAcceptFailed(&endpointPair, err)
		return
	}

	//  Create the engine object for this connection.
	wl.VStreamListenerBase.CreateEngine(fd)
}

func (wl *WsListener) SocketName(fd base.Fd, socketEnd core.SocketEnd) string {
	var socketName string
	if wl.wss {
		socketName = core.GetSocketNameWss(fd, socketEnd)
	} else {
		socketName = core.GetSocketNameWs(fd, socketEnd)
	}

	return socketName + wl.address.Path()
}

func (wl *WsListener) CreateSocket(addr string) error {
	var address ip.TcpAddress
	address.CtorTcpAddress()
	var err error
	var flag int

	wl.S, err = core.TcpOpenSocket(addr, &wl.Options, true, true, &address)
	if wl.S == base.RetiredFd {
		return err
	}

	//  TODO why is this only done for the listener?
	core.MakeSocketNoninheritable(wl.S)

	//  Allow reusing of the address.
	flag = 1
	err = sys.SetsockoptInt(wl.S, sys.SOL_SOCKET, sys.SO_REUSEADDR, flag)
	base.NoError(err)

	//  Bind the socket to the network interface and port.
	err = sys.Bind(wl.S, address.Addr())
	if err != nil {
		goto error
	}

	//  Listen for incoming connections.
	err = sys.Listen(wl.S, wl.Options.Backlog)
	if err != nil {
		goto error
	}

	return nil

error:
	wl.VStreamListenerBase.Close()
	return err
}

// SetLocalAddress sets address to listen on.
func (wl *WsListener) SetLocalAddress(addr string) error {
	if wl.Options.UseFd != -1 {
		//  in this case, the addr passed is not used and ignored, since the
		//  socket was already created by the application
		wl.S = base.Fd(wl.Options.UseFd)
	} else {
		if err := wl.address.Resolve(addr, true, wl.Options.Ipv6); err != nil {
			return err
		}

		//  remove the path, otherwise resolving the port will fail with wildcard
		var hostAddress string
		if delim := strings.LastIndexByte(addr, '/'); delim != -1 {
			hostAddress = addr[:delim]
		} else {
			hostAddress = addr
		}

		if err := wl.CreateSocket(hostAddress); err != nil {
			return err
		}
	}

	wl.Endpoint = wl.VStreamListenerBase.SocketName(wl.S, core.SocketEndLocal)

	endpointPair := base.MakeUnconnectedBindEndpointPair(wl.Endpoint)
	wl.Socket.EventListening(&endpointPair, wl.S)
	return nil
}

// Accept accepts the new connection. Returns the file descriptor of the
// newly created connection. The function may return RetiredFd
// if the connection was dropped while waiting in the listen backlog
// or was denied because of accept filters.
func (wl *WsListener) Accept() (base.Fd, error) {
	//  The situation where connection cannot be accepted due to insufficient
	//  resources is considered valid and treated by ignoring the connection.
	//  Accept one connection and deal with different failure modes.
	base.ZmqAssert(wl.S != base.RetiredFd)

	sock, _, err := sys.Accept(wl.S)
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

	if core.SetNosigpipe(sock) != 0 {
		err := sys.Close(sock)
		base.NoError(err)
		return base.RetiredFd, nil
	}

	// Set the IP Type-Of-Service priority for this client socket
	if wl.Options.Tos != 0 {
		core.SetIpTypeOfService(sock, wl.Options.Tos)
	}

	// Set the protocol-defined priority for this client socket
	if wl.Options.Priority != 0 {
		core.SetSocketPriority(sock, wl.Options.Priority)
	}

	return sock, nil
}

func (wl *WsListener) CreateEngine(fd base.Fd) {
	endpointPair := base.NewEndpointUriPair(
		wl.VStreamListenerBase.SocketName(fd, core.SocketEndLocal),
		wl.VStreamListenerBase.SocketName(fd, core.SocketEndRemote), base.EndpointTypeBind)

	var engine core.IEngine
	if wl.wss {
		wssEngine, err := NewWssEngine(fd, &wl.Options, &endpointPair, &wl.address,
			false, wl.tlsCred, "")
		if err != nil {
			//  The socketpair of the TLS bridge could not be made (the
			//  descriptor is closed). The connection is dropped.
			endpointPair := base.MakeUnconnectedBindEndpointPair(wl.Endpoint)
			wl.Socket.EventAcceptFailed(&endpointPair, err)
			return
		}
		engine = wssEngine
	} else {
		engine = zmqengine.NewWsEngine(fd, &wl.Options, &endpointPair, &wl.address, false)
	}

	//  Choose I/O thread to run connecter in. Given that we are already
	//  running in an I/O thread, there must be at least one available.
	ioThread := wl.ChooseIoThread(wl.Options.Affinity)
	base.ZmqAssert(ioThread != nil)

	//  Create and launch a session object.
	session := core.SessionBaseCreate(ioThread, false, wl.Socket, &wl.Options, nil)
	base.ErrnoAssert(session != nil, base.EINVAL)
	session.IncSeqnum()
	wl.LaunchChild(&session.Own)
	wl.SendAttach(session, engine, false)

	wl.Socket.EventAccepted(&endpointPair, fd)
}

// init registers the listener with bind (see RegisterListener), under ws and
// under wss.
func init() {
	core.RegisterListener(core.ProtocolNameWs, func(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options) core.IListener {
		return NewWsListener(ioThread, socket, options, false)
	})
	core.RegisterListener(core.ProtocolNameWss, func(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options) core.IListener {
		return NewWsListener(ioThread, socket, options, true)
	})
}
