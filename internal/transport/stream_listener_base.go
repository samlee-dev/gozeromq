package transport

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	zmqengine "github.com/samlee-dev/gozeromq/internal/engine"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// IStreamListenerBase holds the methods of a stream listener that the
// transport-specific listeners implement.
type IStreamListenerBase interface {
	core.IOwn
	core.IPollEvents

	SocketName(fd base.Fd, socketEnd core.SocketEnd) string

	//  Close the listening socket.
	Close() error

	CreateEngine(fd base.Fd)
}

// StreamListenerBase is the part common to the stream-oriented listeners
// (tcp, ipc, ws...).
type StreamListenerBase struct {
	core.Own
	core.IoObject

	//  The most derived object; virtual methods are called through it.
	VStreamListenerBase IStreamListenerBase

	//  Underlying socket.
	S base.Fd

	//  Handle corresponding to the listening socket.
	handle core.IoObjectHandle

	//  Socket the listener belongs to.
	Socket *core.SocketBase

	// String representation of endpoint to bind to
	Endpoint string
}

// SetVirtualStreamListenerBase records the most derived object.
func (slb *StreamListenerBase) SetVirtualStreamListenerBase(v IStreamListenerBase) {
	slb.VStreamListenerBase = v
	slb.Own.SetVirtualOwn(v)
	slb.IoObject.SetVirtualIoObject(v)
}

func (slb *StreamListenerBase) CtorStreamListenerBase(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options) {
	slb.Own.CtorOwnIoThread(ioThread, options)
	slb.IoObject.CtorIoObject(ioThread)
	slb.S = base.RetiredFd
	slb.handle = nil
	slb.Socket = socket
}

func (slb *StreamListenerBase) Delete() {
	base.ZmqAssert(slb.S == base.RetiredFd)
	base.ZmqAssert(slb.handle == nil)

	slb.IoObject.Delete()
	slb.Own.Delete()
}

// GetLocalAddress gets the bound address for use with wildcards. It returns
// -1 when the address is empty; errno is not set.
func (slb *StreamListenerBase) GetLocalAddress(addr *string) int {
	*addr = slb.VStreamListenerBase.SocketName(slb.S, core.SocketEndLocal)
	if *addr == "" {
		return -1
	}
	return 0
}

//  Handlers for incoming commands.

func (slb *StreamListenerBase) ProcessPlug() {
	//  Start polling for incoming connections.
	slb.handle = slb.AddFd(slb.S)
	slb.SetPollin(slb.handle)
}

func (slb *StreamListenerBase) ProcessTerm(linger int) {
	slb.RmFd(slb.handle)
	slb.handle = nil
	slb.VStreamListenerBase.Close()
	slb.Own.ProcessTerm(linger)
}

// Close closes the listening socket.
func (slb *StreamListenerBase) Close() error {
	// TODO this is identical to StreamConnecterBase.Close

	base.ZmqAssert(slb.S != base.RetiredFd)
	err := sys.Close(slb.S)
	base.NoError(err)
	endpointPair := base.MakeUnconnectedBindEndpointPair(slb.Endpoint)
	slb.Socket.EventClosed(&endpointPair, slb.S)
	slb.S = base.RetiredFd

	return nil
}

func (slb *StreamListenerBase) CreateEngine(fd base.Fd) {
	endpointPair := base.NewEndpointUriPair(
		slb.VStreamListenerBase.SocketName(fd, core.SocketEndLocal),
		slb.VStreamListenerBase.SocketName(fd, core.SocketEndRemote), base.EndpointTypeBind)

	var engine core.IEngine
	if slb.Options.RawSocket {
		engine = zmqengine.NewRawEngine(fd, &slb.Options, &endpointPair)
	} else {
		engine = zmqengine.NewZmtpEngine(fd, &slb.Options, &endpointPair)
	}

	//  Choose I/O thread to run connecter in. Given that we are already
	//  running in an I/O thread, there must be at least one available.
	ioThread := slb.ChooseIoThread(slb.Options.Affinity)
	base.ZmqAssert(ioThread != nil)

	//  Create and launch a session object.
	session := core.SessionBaseCreate(ioThread, false, slb.Socket, &slb.Options, nil)
	base.ErrnoAssert(session != nil, base.EINVAL)
	session.IncSeqnum()
	slb.LaunchChild(&session.Own)
	slb.SendAttach(session, engine, false)

	slb.Socket.EventAccepted(&endpointPair, fd)
}
