package ipc

import (
	"os/user"
	"runtime"
	"strconv"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
	"github.com/samlee-dev/gozeromq/internal/transport"
)

// IpcListener listens for and accepts ipc (UNIX domain socket) connections.
type IpcListener struct {
	transport.StreamListenerBase

	//  True, if the underlying file for UNIX domain socket exists.
	hasFile bool

	//  Name of the temporary directory (if any) that has the
	//  UNIX domain socket
	tmpSocketDirname string

	//  Name of the file associated with the UNIX domain address.
	filename string
}

func NewIpcListener(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options) *IpcListener {
	il := &IpcListener{}
	il.CtorIpcListener(ioThread, socket, options)
	return il
}

func (il *IpcListener) CtorIpcListener(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options) {
	il.StreamListenerBase.CtorStreamListenerBase(ioThread, socket, options)
	il.SetVirtualStreamListenerBase(il)
	il.hasFile = false
	il.tmpSocketDirname = ""
	il.filename = ""
}

//  Handlers for I/O events.

func (il *IpcListener) InEvent() {
	fd, err := il.Accept()

	//  If connection was reset by the peer in the meantime, just ignore it.
	//  TODO: Handle specific errors like ENFILE/EMFILE etc.
	if fd == base.RetiredFd {
		endpointPair := base.MakeUnconnectedBindEndpointPair(il.Endpoint)
		il.Socket.EventAcceptFailed(&endpointPair, err)
		return
	}

	//  Create the engine object for this connection.
	il.VStreamListenerBase.CreateEngine(fd)
}

func (il *IpcListener) SocketName(fd base.Fd, socketEnd core.SocketEnd) string {
	return core.GetSocketNameIpc(fd, socketEnd)
}

// SetLocalAddress sets address to listen on.
func (il *IpcListener) SetLocalAddress(addr string) error {
	var address ip.IpcAddress
	var endpointPair base.EndpointUriPair
	var err error

	//  Allow wildcard file
	if il.Options.UseFd == -1 && len(addr) > 0 && addr[0] == '*' {
		err = core.CreateIpcWildcardAddress(&il.tmpSocketDirname, &addr)
		if err != nil {
			return err
		}
	}

	//  Get rid of the file associated with the UNIX domain socket that
	//  may have been left behind by the previous run of the application.
	//  MUST NOT unlink if the FD is managed by the user, or it will stop
	//  working after the first client connects. The user will take care of
	//  cleaning up the file after the service is stopped.
	if il.Options.UseFd == -1 {
		sys.Unlink(addr)
	}
	il.filename = ""

	//  Initialise the address structure.
	address.CtorIpcAddress()
	err = address.Resolve(addr)
	if err != nil {
		if il.tmpSocketDirname != "" {
			// We need to preserve errno to return to the user
			sys.Rmdir(il.tmpSocketDirname)
			il.tmpSocketDirname = ""
		}
		address.Delete()
		return err
	}

	address.ToString(&il.Endpoint)

	if il.Options.UseFd != -1 {
		il.S = base.Fd(il.Options.UseFd)
	} else {
		//  Create a listening socket.
		il.S, err = core.OpenSocket(sys.AF_UNIX, sys.SOCK_STREAM, 0)
		if il.S == base.RetiredFd {
			if il.tmpSocketDirname != "" {
				// We need to preserve errno to return to the user
				sys.Rmdir(il.tmpSocketDirname)
				il.tmpSocketDirname = ""
			}
			address.Delete()
			return err
		}

		//  Bind the socket to the file path.
		err = sys.Bind(il.S, address.Addr())
		if err != nil {
			goto error
		}

		//  Listen for incoming connections.
		err = sys.Listen(il.S, il.Options.Backlog)
		if err != nil {
			goto error
		}
	}

	il.filename = addr
	il.hasFile = true

	endpointPair = base.MakeUnconnectedBindEndpointPair(il.Endpoint)
	il.Socket.EventListening(&endpointPair, il.S)
	address.Delete()
	return nil

error:
	il.VStreamListenerBase.Close()
	address.Delete()
	return err
}

func (il *IpcListener) Close() error {
	base.ZmqAssert(il.S != base.RetiredFd)
	fdForEvent := il.S
	err := sys.Close(il.S)
	base.NoError(err)

	il.S = base.RetiredFd

	if il.hasFile && il.Options.UseFd == -1 {
		if il.tmpSocketDirname != "" {
			//  TODO review this behaviour, it is inconsistent with the use of
			//  unlink in open; however, we must at least remove the file
			//  before removing the directory, otherwise it will always fail
			err = sys.Unlink(il.filename)

			if err == nil {
				err = sys.Rmdir(il.tmpSocketDirname)
				il.tmpSocketDirname = ""
			}
		}

		if err != nil {
			endpointPair := base.MakeUnconnectedBindEndpointPair(il.Endpoint)
			il.Socket.EventCloseFailed(&endpointPair, err)
			return err
		}
	}

	endpointPair := base.MakeUnconnectedBindEndpointPair(il.Endpoint)
	il.Socket.EventClosed(&endpointPair, fdForEvent)
	return nil
}

// Filter filters new connections if the OS provides a mechanism to get
// the credentials of the peer process.  Called from Accept.
func (il *IpcListener) Filter(sock base.Fd) bool {
	if len(il.Options.IpcUidAcceptFilters) == 0 &&
		len(il.Options.IpcPidAcceptFilters) == 0 &&
		len(il.Options.IpcGidAcceptFilters) == 0 {
		return true
	}

	//  Where the system gives no process id, the option that sets process
	//  filters is refused: IpcPidAcceptFilters is empty.
	uid, gid, pid, err := sys.PeerCred(sock)
	if err != nil {
		return false
	}
	_, uidFound := il.Options.IpcUidAcceptFilters[uid]
	_, gidFound := il.Options.IpcGidAcceptFilters[gid]
	_, pidFound := il.Options.IpcPidAcceptFilters[pid]
	if uidFound || gidFound || pidFound {
		return true
	}

	//  Accept the peer when its user is a member of an accepted group.
	//  os/user does not give the members of a group: the groups of the
	//  user (User.GroupIds, its primary group included) are checked
	//  instead.
	pw, err := user.LookupId(strconv.FormatUint(uint64(uid), 10))
	if err != nil {
		return false
	}
	groupIds, err := pw.GroupIds()
	if err != nil {
		return false
	}
	for it := range il.Options.IpcGidAcceptFilters {
		gr := strconv.FormatUint(uint64(it), 10)
		for _, mem := range groupIds {
			if mem == gr {
				return true
			}
		}
	}
	return false
}

// Accept accepts the new connection. Returns the file descriptor of the
// newly created connection. The function may return RetiredFd
// if the connection was dropped while waiting in the listen backlog.
//
// When the connection is dropped after a successful accept (accept filters,
// SO_NOSIGPIPE) the error is nil.
func (il *IpcListener) Accept() (base.Fd, error) {
	//  Accept one connection and deal with different failure modes.
	//  The situation where connection cannot be accepted due to insufficient
	//  resources is considered valid and treated by ignoring the connection.
	base.ZmqAssert(il.S != base.RetiredFd)
	sock, _, err := sys.Accept(il.S)
	if err != nil {
		sock = base.RetiredFd
	}
	if sock == base.RetiredFd {
		//  Windows also reports a connection reset before it was accepted
		//  (WSAECONNRESET).
		base.ErrnoAssert(err == base.EAGAIN || err == base.EWOULDBLOCK || err == base.EINTR ||
			err == base.ECONNABORTED || err == base.EPROTO ||
			err == base.ENFILE ||
			(runtime.GOOS == "windows" && err == base.ECONNRESET), err)
		return base.RetiredFd, err
	}

	core.MakeSocketNoninheritable(sock)

	// IPC accept() filters
	if !il.Filter(sock) {
		err := sys.Close(sock)
		base.NoError(err)
		return base.RetiredFd, nil
	}

	if core.SetNosigpipe(sock) != 0 {
		err := sys.Close(sock)
		base.NoError(err)
		return base.RetiredFd, nil
	}

	return sock, nil
}

// init registers the listener with bind (see RegisterListener).
func init() {
	core.RegisterListener(core.ProtocolNameIpc, func(ioThread *core.IoThread, socket *core.SocketBase, options *core.Options) core.IListener {
		return NewIpcListener(ioThread, socket, options)
	})
}
