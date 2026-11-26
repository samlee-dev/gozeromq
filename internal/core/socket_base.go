package core

import (
	"encoding/binary"
	"math"
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// EAGAINDROP is the error Xsend returns when the pipe is dead while a
// multi-part send is in progress and the message can't be recovered. Send drops the message
// silently in blocking mode and reports EAGAIN otherwise: it is never
// returned to the user.
const EAGAINDROP = sys.Errno(base.ZMQ_HAUSNUMERO + 1000)

// ISocketBase holds the overridable methods of SocketBase.
type ISocketBase interface {
	IOwn

	//  Query the state of a specific peer. The default implementation
	//  always returns an ENOTSUP error.
	PeerState(routingId []byte) (int, error)

	//  Concrete algorithms for the x- methods are to be defined by
	//  individual socket types.
	XattachPipe(pipe *Pipe, subscribeToAll bool, locallyInitiated bool)

	//  The default implementation assumes there are no specific socket
	//  options for the particular socket type. If not so, override this
	//  method.
	Xsetsockopt(option int, optval []byte) error

	//  The default implementation assumes there are no specific socket
	//  options for the particular socket type. If not so, override this
	//  method.
	Xgetsockopt(option int, optval []byte, optvallen *int) error

	//  The default implementation assumes that send is not supported.
	//  Xsend may return EAGAINDROP.
	XhasOut() bool
	Xsend(msg *Msg) error

	//  The default implementation assumes that recv in not supported.
	XhasIn() bool
	Xrecv(msg *Msg) error

	//  IPipeEvents will be forwarded to these functions.
	XreadActivated(pipe *Pipe)
	XwriteActivated(pipe *Pipe)
	Xhiccuped(pipe *Pipe)
	XpipeTerminated(pipe *Pipe)

	//  the default implementation assumes that joub and leave are not supported.
	Xjoin(group string) error
	Xleave(group string) error
}

// socketBaseEndpointPipe is an endpoint's owned object (listener or session)
// and its pipe.
type socketBaseEndpointPipe struct {
	first  *Own
	second *Pipe
}

// SocketBaseInprocs is the map of open inproc endpoints.
type SocketBaseInprocs struct {
	//  The pipes of a key are kept in insertion order.
	inprocs map[string][]*Pipe
}

// SocketBase is the base of all socket types.
type SocketBase struct {
	Own
	base.ArrayItem

	//  The most derived object; overridable methods are called through it.
	VSocketBase ISocketBase

	//  Mutex for synchronize access to the socket in thread safe mode
	//  (The code relies on the mutex being recursive.)
	Sync base.RecursiveMutex

	//  Map of open endpoints. The entries of a key are kept in insertion
	//  order.
	endpoints map[string][]socketBaseEndpointPipe

	//  Map of open inproc endpoints.
	inprocs SocketBaseInprocs

	//  Used to check whether the object is a socket.
	tag uint32

	//  If true, associated context was already terminated.
	ctxTerminated bool

	//  If true, object should have been already destroyed. However,
	//  destruction is delayed while we unwind the stack to the point
	//  where it doesn't intersect the object being destroyed.
	destroyed bool

	//  Socket's mailbox object.
	mailbox IMailbox

	//  List of attached pipes.
	pipes base.Array[Pipe]

	//  Reaper's poller and handle of this socket within it.
	poller *Poller
	handle PollerHandle

	//  Timestamp of when commands were processed the last time.
	lastTsc uint64

	//  Number of messages received since last command processing.
	ticks int

	//  True if the last message received had MORE flag set.
	rcvmore bool

	//  Improves efficiency of time measurement.
	clock base.Clock

	// Monitor socket;
	monitorSocket *SocketBase

	// Bitmask of events being monitored
	monitorEvents int64

	// Last socket endpoint resolved URI
	lastEndpoint string

	// Indicate if the socket is thread safe
	threadSafe bool

	// Signaler to be used in the reaping stage
	reaperSignaler *base.Signaler

	// Mutex to synchronize access to the monitor Pair socket
	monitorSync base.Mutex

	// Add a flag for mark disconnect action
	disconnected bool
}

// SetVirtualSocketBase records the most derived object.
func (sb *SocketBase) SetVirtualSocketBase(v ISocketBase) {
	sb.VSocketBase = v
	sb.Own.SetVirtualOwn(v)
}

// CtorSocketBaseInprocs initialises the map.
func (sbi *SocketBaseInprocs) CtorSocketBaseInprocs() {
	sbi.inprocs = make(map[string][]*Pipe)
}

func (sbi *SocketBaseInprocs) Emplace(endpointUri string, pipe *Pipe) {
	sbi.inprocs[endpointUri] = append(sbi.inprocs[endpointUri], pipe)
}

func (sbi *SocketBaseInprocs) ErasePipes(endpointUriStr string) error {
	range_ := sbi.inprocs[endpointUriStr]
	if len(range_) == 0 {
		return base.ENOENT
	}

	for it := range range_ {
		range_[it].SendDisconnectMsg()
		range_[it].Terminate(true)
	}
	delete(sbi.inprocs, endpointUriStr)
	return nil
}

func (sbi *SocketBaseInprocs) ErasePipe(pipe *Pipe) {
	for endpointUriStr, range_ := range sbi.inprocs {
		for it := range range_ {
			if range_[it] == pipe {
				range_ = append(range_[:it], range_[it+1:]...)
				if len(range_) == 0 {
					delete(sbi.inprocs, endpointUriStr)
				} else {
					sbi.inprocs[endpointUriStr] = range_
				}
				return
			}
		}
	}
}

// CheckTag returns false if object is not a socket.
func (sb *SocketBase) CheckTag() bool {
	return sb.tag == 0xbaddecaf
}

// IsThreadSafe returns whether the socket is thread-safe.
func (sb *SocketBase) IsThreadSafe() bool {
	return sb.threadSafe
}

// IListener is what Bind needs of a listener. See RegisterListener.
type IListener interface {
	IOwn
	GetOwn() *Own
	SetLocalAddress(addr string) error
	GetLocalAddress(addr *string) int
}

// socketBaseListeners holds the constructor of the listener of each
// connection-oriented transport, filled by RegisterListener.
var socketBaseListeners = map[string]func(ioThread *IoThread, socket *SocketBase, options *Options) IListener{}

// RegisterListener records the constructor of the listener of the
// transport protocol ("tcp", "ipc"), for Bind: the listeners are in
// packages that import this one.
func RegisterListener(protocol string, create func(ioThread *IoThread, socket *SocketBase, options *Options) IListener) {
	socketBaseListeners[protocol] = create
}

// socketBaseTypes holds the constructor of each socket type, filled by
// RegisterSocketType. See SocketBaseCreate.
var socketBaseTypes = map[int]func(parent *Ctx, tid uint32, sid int) *SocketBase{}

// RegisterSocketType records the constructor of the socket type type_
// (ZMQ_PAIR...), for SocketBaseCreate. Each socket type package calls it
// from its init function.
func RegisterSocketType(type_ int, create func(parent *Ctx, tid uint32, sid int) *SocketBase) {
	socketBaseTypes[type_] = create
}

// SocketBaseCreate creates a socket of a specified type.
func SocketBaseCreate(type_ int, parent *Ctx, tid uint32, sid int) (*SocketBase, error) {
	var s *SocketBase
	switch type_ {
	case base.ZMQ_PAIR, base.ZMQ_PUB, base.ZMQ_SUB, base.ZMQ_REQ, base.ZMQ_REP, base.ZMQ_DEALER, base.ZMQ_ROUTER,
		base.ZMQ_PULL, base.ZMQ_PUSH, base.ZMQ_XPUB, base.ZMQ_XSUB, base.ZMQ_STREAM, base.ZMQ_SERVER,
		base.ZMQ_CLIENT, base.ZMQ_RADIO, base.ZMQ_DISH, base.ZMQ_GATHER, base.ZMQ_SCATTER, base.ZMQ_DGRAM,
		base.ZMQ_PEER, base.ZMQ_CHANNEL:
		//  The socket types are in packages that import this one, so each
		//  registers its constructor (see RegisterSocketType).
		s = socketBaseTypes[type_](parent, tid, sid)
	default:
		return nil, base.EINVAL
	}

	if s.mailbox == nil {
		s.destroyed = true
		s.vOwn.Delete()
		s = nil
		//  The mailbox' signaler could not be created: the process ran out
		//  of file descriptors.
		return nil, base.EMFILE
	}

	return s, nil
}

// CtorSocketBase initialises the socket. It is called by the constructors
// of the socket types.
func (sb *SocketBase) CtorSocketBase(parent *Ctx, tid uint32, sid int, threadSafe bool) {
	sb.Own.CtorOwn(parent, tid)
	sb.ArrayItem.CtorArrayItem()
	sb.endpoints = make(map[string][]socketBaseEndpointPipe)
	sb.inprocs.CtorSocketBaseInprocs()
	sb.tag = 0xbaddecaf
	sb.ctxTerminated = false
	sb.destroyed = false
	sb.pipes.CtorArray(PipeArrayItem3)
	sb.poller = nil
	sb.handle = nil
	sb.lastTsc = 0
	sb.ticks = 0
	sb.rcvmore = false
	sb.clock.CtorClock()
	sb.monitorSocket = nil
	sb.monitorEvents = 0
	sb.threadSafe = threadSafe
	sb.reaperSignaler = nil

	sb.Options.socketId = sid
	ipv6, _ := parent.Int(base.ZMQ_IPV6)
	sb.Options.Ipv6 = (ipv6 != 0)
	blocky, _ := parent.Int(base.ZMQ_BLOCKY)
	if blocky != 0 {
		sb.Options.Linger.Store(-1)
	} else {
		sb.Options.Linger.Store(0)
	}
	zeroCopy, _ := parent.Int(base.ZMQ_ZERO_COPY_RECV)
	sb.Options.ZeroCopy = zeroCopy != 0

	if sb.threadSafe {
		sb.mailbox = NewMailboxSafe(&sb.Sync)
		base.ZmqAssert(sb.mailbox != nil)
	} else {
		m := NewMailbox()
		base.ZmqAssert(m != nil)

		//  The mailbox gets its fd only when one is asked for (ZMQ_FD,
		//  polling, reaping): see base.Signaler.
		if m.Valid() {
			sb.mailbox = m
		} else {
			m.Delete()
			m = nil
			sb.mailbox = nil
		}
	}
}

// PeerState: query the state of a specific peer. The default
// implementation always returns an ENOTSUP error.
func (sb *SocketBase) PeerState(routingId []byte) (int, error) {
	//  Only ROUTER sockets support this
	return -1, base.ENOTSUP
}

func (sb *SocketBase) Delete() {
	if sb.mailbox != nil {
		sb.mailbox.Delete()
		sb.mailbox = nil
	}

	if sb.reaperSignaler != nil {
		sb.reaperSignaler.Delete()
		sb.reaperSignaler = nil
	}

	sb.monitorSync.Lock()
	sb.StopMonitor(true)

	base.ZmqAssert(sb.destroyed)
	sb.monitorSync.Unlock()

	sb.Own.Delete()
}

// Mailbox returns the mailbox associated with this socket.
func (sb *SocketBase) Mailbox() IMailbox {
	return sb.mailbox
}

// Stop interrupts blocking call if the socket is stuck in one. This function
// can be called from a different thread!
func (sb *SocketBase) Stop() {
	//  Called by ctx when it is terminated (zmq_ctx_term).
	//  'stop' command is sent from the threads that called zmq_ctx_term to
	//  the thread owning the socket. This way, blocking call in the
	//  owner thread can be interrupted.
	sb.SendStop()
}

// SocketBaseParseUri parses URI string.
//
// TODO consider renaming protocol to scheme in conformance with RFC 3986
// terminology, but this requires extensive changes to be consistent
func SocketBaseParseUri(uri string, protocol *string, path *string) error {
	pos := strings.Index(uri, "://")
	if pos == -1 {
		return base.EINVAL
	}
	*protocol = uri[:pos]
	*path = uri[pos+3:]

	if *protocol == "" || *path == "" {
		return base.EINVAL
	}
	return nil
}

// CheckProtocol checks whether transport protocol, as specified in connect
// or bind, is available and compatible with the socket type.
func (sb *SocketBase) CheckProtocol(protocol string) error {
	//  First check out whether the protocol is something we are aware of.
	// TODO(port): tipc, vmci, pgm, norm
	if protocol != ProtocolNameInproc &&
		protocol != ProtocolNameIpc &&
		protocol != ProtocolNameTcp &&
		protocol != ProtocolNameWs &&
		protocol != ProtocolNameWss &&
		protocol != ProtocolNameUdp {
		return base.EPROTONOSUPPORT
	}

	//  Check whether socket type and transport protocol match.
	//  Specifically, multicast protocols can't be combined with
	//  bi-directional messaging patterns (socket types).
	if protocol == ProtocolNameUdp &&
		(sb.Options.Type != base.ZMQ_DISH && sb.Options.Type != base.ZMQ_RADIO &&
			sb.Options.Type != base.ZMQ_DGRAM) {
		return base.ENOCOMPATPROTO
	}

	//  Protocol is available.
	return nil
}

// AttachPipe registers the pipe with this socket.
func (sb *SocketBase) AttachPipe(pipe *Pipe, subscribeToAll bool, locallyInitiated bool) {
	//  First, register the pipe so that we can terminate it later on.
	pipe.SetEventSink(sb)
	sb.pipes.PushBack(pipe)

	//  Let the derived socket type know about new pipe.
	sb.VSocketBase.XattachPipe(pipe, subscribeToAll, locallyInitiated)

	//  If the socket is already being closed, ask any new pipes to terminate
	//  straight away.
	if sb.IsTerminating() {
		sb.RegisterTermAcks(1)
		pipe.Terminate(false)
	}
}

//  Interface for communication with the API layer.

func (sb *SocketBase) Setsockopt(option int, optval []byte) error {
	if sb.threadSafe {
		sb.Sync.Lock()
		defer sb.Sync.Unlock()
	}

	if sb.ctxTerminated {
		return base.ETERM
	}

	//  First, check whether specific socket type overloads the option.
	err := sb.VSocketBase.Xsetsockopt(option, optval)
	if err != base.EINVAL {
		return err
	}

	//  If the socket type doesn't support the option, pass it to
	//  the generic option parser.
	err = sb.Options.Setsockopt(option, optval)
	sb.UpdatePipeOptions(option)

	return err
}

func (sb *SocketBase) Getsockopt(option int, optval []byte, optvallen *int) error {
	if sb.threadSafe {
		sb.Sync.Lock()
		defer sb.Sync.Unlock()
	}

	if sb.ctxTerminated {
		return base.ETERM
	}

	//  First, check whether specific socket type overloads the option.
	if err := sb.VSocketBase.Xgetsockopt(option, optval, optvallen); err != base.EINVAL {
		return err
	}

	if option == base.ZMQ_RCVMORE {
		rcvmore := 0
		if sb.rcvmore {
			rcvmore = 1
		}
		return DoGetsockoptInt(optval, optvallen, rcvmore)
	}

	if option == base.ZMQ_FD {
		if sb.threadSafe {
			// thread safe socket doesn't provide file descriptor
			return base.EINVAL
		}

		fd := sb.mailbox.(*Mailbox).Fd()
		if fd == base.RetiredFd {
			//  The eventfd is created on demand: out of descriptors.
			return base.EMFILE
		}
		return DoGetsockoptFd(optval, optvallen, fd)
	}

	if option == base.ZMQ_EVENTS {
		err := sb.ProcessCommands(0, false)
		if err == base.EINTR || err == base.ETERM {
			return err
		}
		base.NoError(err)

		events := 0
		if sb.HasOut() {
			events |= base.ZMQ_POLLOUT
		}
		if sb.HasIn() {
			events |= base.ZMQ_POLLIN
		}
		return DoGetsockoptInt(optval, optvallen, events)
	}

	if option == base.ZMQ_LAST_ENDPOINT {
		return DoGetsockoptString(optval, optvallen, sb.lastEndpoint)
	}

	if option == base.ZMQ_THREAD_SAFE {
		threadSafe := 0
		if sb.threadSafe {
			threadSafe = 1
		}
		return DoGetsockoptInt(optval, optvallen, threadSafe)
	}

	return sb.Options.Getsockopt(option, optval, optvallen)
}

//  Joining and leaving groups

func (sb *SocketBase) Join(group string) error {
	if sb.threadSafe {
		sb.Sync.Lock()
		defer sb.Sync.Unlock()
	}

	return sb.VSocketBase.Xjoin(group)
}

func (sb *SocketBase) Leave(group string) error {
	if sb.threadSafe {
		sb.Sync.Lock()
		defer sb.Sync.Unlock()
	}

	return sb.VSocketBase.Xleave(group)
}

func (sb *SocketBase) AddSignaler(s *base.Signaler) {
	base.ZmqAssert(sb.threadSafe)

	sb.Sync.Lock()
	defer sb.Sync.Unlock()
	sb.mailbox.(*MailboxSafe).AddSignaler(s)
}

func (sb *SocketBase) RemoveSignaler(s *base.Signaler) {
	base.ZmqAssert(sb.threadSafe)

	sb.Sync.Lock()
	defer sb.Sync.Unlock()
	sb.mailbox.(*MailboxSafe).RemoveSignaler(s)
}

func (sb *SocketBase) Bind(endpointUri string) error {
	if sb.threadSafe {
		sb.Sync.Lock()
		defer sb.Sync.Unlock()
	}

	if sb.ctxTerminated {
		return base.ETERM
	}

	//  Process pending commands, if any.
	err := sb.ProcessCommands(0, false)
	if err != nil {
		return err
	}

	//  Parse endpointUri string.
	var protocol string
	var address string
	if err := SocketBaseParseUri(endpointUri, &protocol, &address); err != nil {
		return err
	}
	if err := sb.CheckProtocol(protocol); err != nil {
		return err
	}

	if protocol == ProtocolNameInproc {
		endpoint := Endpoint{sb, sb.Options.Copy()}
		err = sb.RegisterEndpoint(endpointUri, &endpoint)
		if err == nil {
			sb.ConnectPending(endpointUri, sb)
			sb.lastEndpoint = endpointUri
			sb.Options.connected = true
		}
		return err
	}

	// TODO(port): pgm, epgm, norm bind, done through connect

	if protocol == ProtocolNameUdp {
		if !(sb.Options.Type == base.ZMQ_DGRAM || sb.Options.Type == base.ZMQ_DISH) {
			return base.ENOCOMPATPROTO
		}

		//  Choose the I/O thread to run the session in.
		ioThread := sb.ChooseIoThread(sb.Options.Affinity)
		if ioThread == nil {
			return base.EMTHREAD
		}

		paddr := NewAddress(protocol, address, sb.Ctx())

		paddr.Resolved.UdpAddr = ip.NewUdpAddress()
		err = paddr.Resolved.UdpAddr.Resolve(address, true, sb.Options.Ipv6)
		if err != nil {
			paddr.Delete()
			paddr = nil
			return err
		}

		session := SessionBaseCreate(ioThread, true, sb, &sb.Options, paddr)
		base.ErrnoAssert(session != nil, base.EINVAL)

		//  Create a bi-directional pipe.
		parents := [2]*Object{&sb.Object, &session.Object}
		newPipes := [2]*Pipe{nil, nil}

		hwms := [2]int{sb.Options.sndhwm, sb.Options.rcvhwm}
		conflates := [2]bool{false, false}
		rc := Pipepair(parents, &newPipes, hwms, conflates)
		base.ErrnoAssert(rc == 0, nil)

		//  Attach local end of the pipe to the socket object.
		sb.AttachPipe(newPipes[0], true, true)
		newpipe := newPipes[0]

		//  Attach remote end of the pipe to the session object later on.
		session.AttachPipe(newPipes[1])

		//  Save last endpoint URI
		sb.lastEndpoint, _ = paddr.ToString()

		//  TODO shouldn't this use lastEndpoint instead of endpointUri? as in the other cases
		endpointPair := base.NewEndpointUriPair(endpointUri, "", base.EndpointTypeNone)
		sb.AddEndpoint(&endpointPair, &session.Own, newpipe)

		return nil
	}

	//  Remaining transports require to be run in an I/O thread, so at this
	//  point we'll choose one.
	ioThread := sb.ChooseIoThread(sb.Options.Affinity)
	if ioThread == nil {
		return base.EMTHREAD
	}

	if protocol == ProtocolNameTcp {
		listener := socketBaseListeners[ProtocolNameTcp](ioThread, sb, &sb.Options)
		err = listener.SetLocalAddress(address)
		if err != nil {
			listener.Delete()
			listener = nil
			endpointPair := base.MakeUnconnectedBindEndpointPair(address)
			sb.EventBindFailed(&endpointPair, err)
			return err
		}

		// Save last endpoint URI
		listener.GetLocalAddress(&sb.lastEndpoint)

		endpointPair := base.MakeUnconnectedBindEndpointPair(sb.lastEndpoint)
		sb.AddEndpoint(&endpointPair, listener.GetOwn(), nil)
		sb.Options.connected = true
		return nil
	}

	if protocol == ProtocolNameWs || protocol == ProtocolNameWss {
		//  The wss flag is chosen by registering the listener under both
		//  names, see RegisterListener.
		listener := socketBaseListeners[protocol](ioThread, sb, &sb.Options)
		err = listener.SetLocalAddress(address)
		if err != nil {
			listener.Delete()
			listener = nil
			endpointPair := base.MakeUnconnectedBindEndpointPair(address)
			sb.EventBindFailed(&endpointPair, err)
			return err
		}

		// Save last endpoint URI
		listener.GetLocalAddress(&sb.lastEndpoint)

		endpointPair := base.MakeUnconnectedBindEndpointPair(sb.lastEndpoint)
		sb.AddEndpoint(&endpointPair, listener.GetOwn(), nil)
		sb.Options.connected = true
		return nil
	}

	if protocol == ProtocolNameIpc {
		listener := socketBaseListeners[ProtocolNameIpc](ioThread, sb, &sb.Options)
		err = listener.SetLocalAddress(address)
		if err != nil {
			listener.Delete()
			listener = nil
			endpointPair := base.MakeUnconnectedBindEndpointPair(address)
			sb.EventBindFailed(&endpointPair, err)
			return err
		}

		// Save last endpoint URI
		listener.GetLocalAddress(&sb.lastEndpoint)

		endpointPair := base.MakeUnconnectedBindEndpointPair(sb.lastEndpoint)
		sb.AddEndpoint(&endpointPair, listener.GetOwn(), nil)
		sb.Options.connected = true
		return nil
	}

	// TODO(port): tipc bind: tipc listener, AddEndpoint

	// TODO(port): vmci bind: vmci listener, AddEndpoint

	base.ZmqAssert(false)
	return nil
}

func (sb *SocketBase) Connect(endpointUri string) error {
	if sb.threadSafe {
		sb.Sync.Lock()
		defer sb.Sync.Unlock()
	}
	return sb.ConnectInternal(endpointUri)
}

func (sb *SocketBase) ConnectInternal(endpointUri string) error {
	if sb.ctxTerminated {
		return base.ETERM
	}

	//  Process pending commands, if any.
	err := sb.ProcessCommands(0, false)
	if err != nil {
		return err
	}

	//  Parse endpointUri string.
	var protocol string
	var address string
	if err := SocketBaseParseUri(endpointUri, &protocol, &address); err != nil {
		return err
	}
	if err := sb.CheckProtocol(protocol); err != nil {
		return err
	}

	if protocol == ProtocolNameInproc {
		//  TODO: inproc connect is specific with respect to creating pipes
		//  as there's no 'reconnect' functionality implemented. Once that
		//  is in place we should follow generic pipe creation algorithm.

		//  Find the peer endpoint.
		peer, _ := sb.FindEndpoint(endpointUri)

		// The total HWM for an inproc connection should be the sum of
		// the binder's HWM and the connector's HWM.
		var sndhwm int
		if peer.socket == nil {
			sndhwm = sb.Options.sndhwm
		} else if sb.Options.sndhwm != 0 && peer.options.rcvhwm != 0 {
			sndhwm = sb.Options.sndhwm + peer.options.rcvhwm
		} else {
			sndhwm = 0
		}
		var rcvhwm int
		if peer.socket == nil {
			rcvhwm = sb.Options.rcvhwm
		} else if sb.Options.rcvhwm != 0 && peer.options.sndhwm != 0 {
			rcvhwm = sb.Options.rcvhwm + peer.options.sndhwm
		} else {
			rcvhwm = 0
		}

		//  Create a bi-directional pipe to connect the peers.
		var parents [2]*Object
		parents[0] = &sb.Object
		if peer.socket == nil {
			parents[1] = &sb.Object
		} else {
			parents[1] = &peer.socket.Object
		}
		newPipes := [2]*Pipe{nil, nil}

		conflate := GetEffectiveConflateOption(&sb.Options)

		var hwms [2]int
		if conflate {
			hwms[0] = -1
			hwms[1] = -1
		} else {
			hwms[0] = sndhwm
			hwms[1] = rcvhwm
		}
		conflates := [2]bool{conflate, conflate}
		rc := Pipepair(parents, &newPipes, hwms, conflates)
		if !conflate {
			newPipes[0].SetHwmsBoost(peer.options.sndhwm,
				peer.options.rcvhwm)
			newPipes[1].SetHwmsBoost(sb.Options.sndhwm, sb.Options.rcvhwm)
		}

		base.ErrnoAssert(rc == 0, nil)

		if peer.socket == nil {
			//  The peer doesn't exist yet so we don't know whether
			//  to send the routing id message or not. To resolve this,
			//  we always send our routing id and drop it later if
			//  the peer doesn't expect it.
			SendRoutingId(newPipes[0], &sb.Options)

			//  If set, send the hello msg of the local socket to the peer.
			if sb.Options.CanSendHelloMsg && len(sb.Options.helloMsg) > 0 {
				SendHelloMsg(newPipes[0], &sb.Options)
			}

			endpoint := Endpoint{sb, sb.Options.Copy()}
			sb.PendConnection(endpointUri, &endpoint, &newPipes)
		} else {
			//  If required, send the routing id of the local socket to the peer.
			if peer.options.RecvRoutingId {
				SendRoutingId(newPipes[0], &sb.Options)
			}

			//  If required, send the routing id of the peer to the local socket.
			if sb.Options.RecvRoutingId {
				SendRoutingId(newPipes[1], &peer.options)
			}

			//  If set, send the hello msg of the local socket to the peer.
			if sb.Options.CanSendHelloMsg && len(sb.Options.helloMsg) > 0 {
				SendHelloMsg(newPipes[0], &sb.Options)
			}

			//  If set, send the hello msg of the peer to the local socket.
			if peer.options.CanSendHelloMsg &&
				len(peer.options.helloMsg) > 0 {
				SendHelloMsg(newPipes[1], &peer.options)
			}

			if peer.options.CanRecvDisconnectMsg &&
				len(peer.options.disconnectMsg) > 0 {
				newPipes[0].SetDisconnectMsg(peer.options.disconnectMsg)
			}

			//  Attach remote end of the pipe to the peer socket. Note that peer's
			//  seqnum was incremented in FindEndpoint function. We don't need it
			//  increased here.
			sb.SendBind(&peer.socket.Own, newPipes[1], false)
		}

		//  Attach local end of the pipe to this socket object.
		sb.AttachPipe(newPipes[0], false, true)

		// Save last endpoint URI
		sb.lastEndpoint = endpointUri

		// remember inproc connections for disconnect
		sb.inprocs.Emplace(endpointUri, newPipes[0])

		sb.Options.connected = true
		return nil
	}
	isSingleConnect := (sb.Options.Type == base.ZMQ_DEALER || sb.Options.Type == base.ZMQ_SUB ||
		sb.Options.Type == base.ZMQ_PUB || sb.Options.Type == base.ZMQ_REQ)
	if isSingleConnect {
		if 0 != len(sb.endpoints[endpointUri]) {
			// There is no valid use for multiple connects for SUB-PUB nor
			// DEALER-ROUTER nor REQ-REP. Multiple connects produces
			// nonsensical results.
			return nil
		}
	}

	//  Choose the I/O thread to run the session in.
	ioThread := sb.ChooseIoThread(sb.Options.Affinity)
	if ioThread == nil {
		return base.EMTHREAD
	}

	paddr := NewAddress(protocol, address, sb.Ctx())

	//  Resolve address (if needed by the protocol)
	if protocol == ProtocolNameTcp {
		//  Do some basic sanity checks on tcp:// address syntax
		//  - hostname starts with digit or letter, with embedded '-' or '.'
		//  - IPv6 address may contain hex chars and colons.
		//  - IPv6 link local address may contain % followed by interface name / zone_id
		//    (Reference: https://tools.ietf.org/html/rfc4007)
		//  - IPv4 address may contain decimal digits and dots.
		//  - Address must end in ":port" where port is *, or numeric
		//  - Address may contain two parts separated by ':'
		//  Following code is quick and dirty check to catch obvious errors,
		//  without trying to be fully accurate.
		//  (`check` is an index into address; len (address) is the position
		//  of the terminating zero of the C string.)
		check := 0
		if check < len(address) &&
			(isalnum(address[check]) || isxdigit(address[check]) || address[check] == '[' ||
				address[check] == ':') {
			check++
			for check < len(address) &&
				(isalnum(address[check]) || isxdigit(address[check]) || address[check] == '.' ||
					address[check] == '-' || address[check] == ':' || address[check] == '%' ||
					address[check] == ';' || address[check] == '[' || address[check] == ']' ||
					address[check] == '_' || address[check] == '*') {
				check++
			}
		}
		//  Assume the worst, now look for success
		rc := -1
		//  Did we reach the end of the address safely?
		if check == len(address) {
			//  Do we have a valid port string? (cannot be '*' in connect
			check = strings.LastIndexByte(address, ':')
			if check != -1 {
				check++
				if check < len(address) && isdigit(address[check]) {
					rc = 0 //  Valid
				}
			}
		}
		if rc == -1 {
			paddr.Delete()
			paddr = nil
			return base.EINVAL
		}
		//  Defer resolution until a socket is opened
		paddr.Resolved.TcpAddr = nil
	} else if protocol == ProtocolNameIpc {
		paddr.Resolved.IpcAddr = ip.NewIpcAddress()
		err = paddr.Resolved.IpcAddr.Resolve(address)
		if err != nil {
			paddr.Delete()
			paddr = nil
			return err
		}
	}

	if protocol == ProtocolNameWs || protocol == ProtocolNameWss {
		if protocol == ProtocolNameWss {
			paddr.Resolved.WssAddr = ip.NewWssAddress()
			paddr.Resolved.WsAddr = &paddr.Resolved.WssAddr.WsAddress
			err = paddr.Resolved.WssAddr.Resolve(address, false, sb.Options.Ipv6)
		} else {
			paddr.Resolved.WsAddr = ip.NewWsAddress()
			err = paddr.Resolved.WsAddr.Resolve(address, false, sb.Options.Ipv6)
		}

		if err != nil {
			paddr.Delete()
			paddr = nil
			return err
		}
	}

	if protocol == ProtocolNameUdp {
		if sb.Options.Type != base.ZMQ_RADIO {
			paddr.Delete()
			paddr = nil
			return base.ENOCOMPATPROTO
		}

		paddr.Resolved.UdpAddr = ip.NewUdpAddress()
		err = paddr.Resolved.UdpAddr.Resolve(address, false, sb.Options.Ipv6)
		if err != nil {
			paddr.Delete()
			paddr = nil
			return err
		}
	}

	// TBD - Should we check address for ZMQ_HAVE_NORM???

	// TODO(port): pgm, epgm connect: pgm address initialisation

	// TODO(port): tipc connect: tipc address resolution

	// TODO(port): vmci connect: vmci address resolution

	//  Create session.
	session := SessionBaseCreate(ioThread, true, sb, &sb.Options, paddr)
	base.ErrnoAssert(session != nil, base.EINVAL)

	//  PGM does not support subscription forwarding; ask for all data to be
	//  sent to this pipe. (same for NORM, currently?)
	subscribeToAll := protocol == ProtocolNameUdp
	var newpipe *Pipe

	if sb.Options.Immediate != 1 || subscribeToAll {
		//  Create a bi-directional pipe.
		parents := [2]*Object{&sb.Object, &session.Object}
		newPipes := [2]*Pipe{nil, nil}

		conflate := GetEffectiveConflateOption(&sb.Options)

		var hwms [2]int
		if conflate {
			hwms[0] = -1
			hwms[1] = -1
		} else {
			hwms[0] = sb.Options.sndhwm
			hwms[1] = sb.Options.rcvhwm
		}
		conflates := [2]bool{conflate, conflate}
		rc := Pipepair(parents, &newPipes, hwms, conflates)
		base.ErrnoAssert(rc == 0, nil)

		//  Attach local end of the pipe to the socket object.
		sb.AttachPipe(newPipes[0], subscribeToAll, true)
		newpipe = newPipes[0]

		//  Attach remote end of the pipe to the session object later on.
		session.AttachPipe(newPipes[1])
	}

	//  Save last endpoint URI
	sb.lastEndpoint, _ = paddr.ToString()

	endpointPair := base.MakeUnconnectedConnectEndpointPair(endpointUri)
	sb.AddEndpoint(&endpointPair, &session.Own, newpipe)
	return nil
}

func (sb *SocketBase) ResolveTcpAddr(endpointUriPair string, tcpAddress string) string {
	// The resolved lastEndpoint is used as a key in the endpoints map.
	// The address passed by the user might not match in the TCP case due to
	// IPv4-in-IPv6 mapping (EG: tcp://[::ffff:127.0.0.1]:9999), so try to
	// resolve before giving up. Given at this stage we don't know whether a
	// socket is connected or bound, try with both.
	if len(sb.endpoints[endpointUriPair]) == 0 {
		tcpAddr := ip.NewTcpAddress()
		err := tcpAddr.Resolve(tcpAddress, false, sb.Options.Ipv6)

		if err == nil {
			tcpAddr.ToString(&endpointUriPair)
			if len(sb.endpoints[endpointUriPair]) == 0 {
				err = tcpAddr.Resolve(tcpAddress, true, sb.Options.Ipv6)
				if err == nil {
					tcpAddr.ToString(&endpointUriPair)
				}
			}
		}
		tcpAddr = nil
	}
	return endpointUriPair
}

// AddEndpoint creates new endpoint ID and adds the endpoint to the map.
func (sb *SocketBase) AddEndpoint(endpointPair *base.EndpointUriPair, endpoint *Own, pipe *Pipe) {
	//  Activate the session. Make it a child of this socket.
	sb.LaunchChild(endpoint)
	sb.endpoints[endpointPair.Identifier()] = append(
		sb.endpoints[endpointPair.Identifier()],
		socketBaseEndpointPipe{endpoint, pipe})

	if pipe != nil {
		pipe.SetEndpointPair(*endpointPair)
	}
}

func (sb *SocketBase) TermEndpoint(endpointUri string) error {
	if sb.threadSafe {
		sb.Sync.Lock()
		defer sb.Sync.Unlock()
	}

	//  Check whether the context hasn't been shut down yet.
	if sb.ctxTerminated {
		return base.ETERM
	}

	//  Process pending commands, if any, since there could be pending unprocessed ProcessOwn()'s
	//  (from LaunchChild() for example) we're asked to terminate now.
	err := sb.ProcessCommands(0, false)
	if err != nil {
		return err
	}

	//  Parse endpointUri string.
	var uriProtocol string
	var uriPath string
	if err := SocketBaseParseUri(endpointUri, &uriProtocol, &uriPath); err != nil {
		return err
	}
	if err := sb.CheckProtocol(uriProtocol); err != nil {
		return err
	}

	endpointUriStr := endpointUri

	// Disconnect an inproc socket
	if uriProtocol == ProtocolNameInproc {
		if err := sb.UnregisterEndpoint(endpointUriStr, sb); err == nil {
			return nil
		}
		return sb.inprocs.ErasePipes(endpointUriStr)
	}

	var resolvedEndpointUri string
	if uriProtocol == ProtocolNameTcp {
		resolvedEndpointUri = sb.ResolveTcpAddr(endpointUriStr, uriPath)
	} else {
		resolvedEndpointUri = endpointUriStr
	}

	//  Find the endpoints range (if any) corresponding to the endpoint URI.
	range_ := sb.endpoints[resolvedEndpointUri]
	if len(range_) == 0 {
		return base.ENOENT
	}

	for it := range range_ {
		//  If we have an associated pipe, terminate it.
		if range_[it].second != nil {
			range_[it].second.Terminate(false)
		}
		sb.TermChild(range_[it].first)
	}
	delete(sb.endpoints, resolvedEndpointUri)

	if sb.Options.ReconnectStop&base.ZMQ_RECONNECT_STOP_AFTER_DISCONNECT != 0 {
		sb.disconnected = true
	}

	return nil
}

func (sb *SocketBase) Send(msg *Msg, flags int) error {
	if sb.threadSafe {
		sb.Sync.Lock()
		defer sb.Sync.Unlock()
	}

	//  Check whether the context hasn't been shut down yet.
	if sb.ctxTerminated {
		return base.ETERM
	}

	//  Check whether message passed to the function is valid.
	if msg == nil || !msg.Check() {
		return base.EFAULT
	}

	//  Process pending commands, if any.
	if err := sb.ProcessCommands(0, true); err != nil {
		return err
	}

	//  Clear any user-visible flags that are set on the message.
	msg.ResetFlags(MsgMore)

	//  At this point we impose the flags on the message.
	if flags&base.ZMQ_SNDMORE != 0 {
		msg.SetFlags(MsgMore)
	}

	msg.ResetMetadata()

	//  Try to send the message using method in each socket class
	err := sb.VSocketBase.Xsend(msg)
	if err == nil {
		return nil
	}
	//  Special case for ZMQ_PUSH: EAGAINDROP means pipe is dead
	//  while a multi-part send is in progress and can't be recovered, so
	//  drop silently when in blocking mode to keep backward compatibility.
	if err == EAGAINDROP {
		if !((flags&base.ZMQ_DONTWAIT != 0) || sb.Options.sndtimeo == 0) {
			err = msg.Close()
			base.NoError(err)
			rc := msg.Init()
			base.ErrnoAssert(rc == 0, nil)
			return nil
		}
		err = base.EAGAIN
	}
	if err != base.EAGAIN {
		return err
	}

	//  In case of non-blocking send we'll simply propagate
	//  the error - including EAGAIN - up the stack.
	if (flags&base.ZMQ_DONTWAIT != 0) || sb.Options.sndtimeo == 0 {
		return err
	}

	//  Compute the time when the timeout should occur.
	//  If the timeout is infinite, don't care.
	timeout := sb.Options.sndtimeo
	var end uint64
	if timeout < 0 {
		end = 0
	} else {
		end = sb.clock.NowMs() + uint64(timeout)
	}

	//  Oops, we couldn't send the message. Wait for the next
	//  command, process it and try to send the message again.
	//  If timeout is reached in the meantime, return EAGAIN.
	for {
		if err := sb.ProcessCommands(timeout, false); err != nil {
			return err
		}
		err = sb.VSocketBase.Xsend(msg)
		if err == nil {
			break
		}
		if err != base.EAGAIN && err != EAGAINDROP {
			return err
		}
		if timeout > 0 {
			timeout = int(int32(end - sb.clock.NowMs()))
			if timeout <= 0 {
				return base.EAGAIN
			}
		}
	}

	return nil
}

func (sb *SocketBase) Recv(msg *Msg, flags int) error {
	if sb.threadSafe {
		sb.Sync.Lock()
		defer sb.Sync.Unlock()
	}

	//  Check whether the context hasn't been shut down yet.
	if sb.ctxTerminated {
		return base.ETERM
	}

	//  Check whether message passed to the function is valid.
	if msg == nil || !msg.Check() {
		return base.EFAULT
	}

	//  Once every InboundPollRate messages check for signals and process
	//  incoming commands. This happens only if we are not polling altogether
	//  because there are messages available all the time. If poll occurs,
	//  ticks is set to zero and thus we avoid this code.
	//
	//  Note that 'recv' uses different command throttling algorithm (the one
	//  described above) from the one used by 'send'. This is because counting
	//  ticks is more efficient than doing RDTSC all the time.
	sb.ticks++
	if sb.ticks == base.InboundPollRate {
		if err := sb.ProcessCommands(0, false); err != nil {
			return err
		}
		sb.ticks = 0
	}

	//  Get the message.
	err := sb.VSocketBase.Xrecv(msg)
	if err != nil && err != base.EAGAIN {
		return err
	}

	//  If we have the message, return immediately.
	if err == nil {
		sb.ExtractFlags(msg)
		return nil
	}

	//  If the message cannot be fetched immediately, there are two scenarios.
	//  For non-blocking recv, commands are processed in case there's an
	//  ActivateRead command already waiting in a command pipe.
	//  If it's not, return EAGAIN.
	if (flags&base.ZMQ_DONTWAIT != 0) || sb.Options.rcvtimeo == 0 {
		if err := sb.ProcessCommands(0, false); err != nil {
			return err
		}
		sb.ticks = 0

		err = sb.VSocketBase.Xrecv(msg)
		if err != nil {
			return err
		}
		sb.ExtractFlags(msg)

		return nil
	}

	//  Compute the time when the timeout should occur.
	//  If the timeout is infinite, don't care.
	timeout := sb.Options.rcvtimeo
	var end uint64
	if timeout < 0 {
		end = 0
	} else {
		end = sb.clock.NowMs() + uint64(timeout)
	}

	//  In blocking scenario, commands are processed over and over again until
	//  we are able to fetch a message.
	block := (sb.ticks != 0)
	for {
		blockTimeout := 0
		if block {
			blockTimeout = timeout
		}
		if err := sb.ProcessCommands(blockTimeout, false); err != nil {
			return err
		}
		err = sb.VSocketBase.Xrecv(msg)
		if err == nil {
			sb.ticks = 0
			break
		}
		if err != base.EAGAIN {
			return err
		}
		block = true
		if timeout > 0 {
			timeout = int(int32(end - sb.clock.NowMs()))
			if timeout <= 0 {
				return base.EAGAIN
			}
		}
	}

	sb.ExtractFlags(msg)
	return nil
}

func (sb *SocketBase) Close() error {
	if sb.threadSafe {
		sb.Sync.Lock()
		defer sb.Sync.Unlock()
	}

	//  Remove all existing signalers for thread safe sockets
	if sb.threadSafe {
		sb.mailbox.(*MailboxSafe).ClearSignalers()
	}

	//  Mark the socket as dead
	sb.tag = 0xdeadbeef

	//  Transfer the ownership of the socket from this application thread
	//  to the reaper thread which will take care of the rest of shutdown
	//  process.
	sb.SendReap(sb)

	return nil
}

//  These functions are used by the polling mechanism to determine
//  which events are to be reported from this socket.

func (sb *SocketBase) HasIn() bool {
	return sb.VSocketBase.XhasIn()
}

func (sb *SocketBase) HasOut() bool {
	return sb.VSocketBase.XhasOut()
}

// StartReaping: using this function reaper thread ask the socket to register
// with its poller.
func (sb *SocketBase) StartReaping(poller *Poller) {
	//  Plug the socket to the reaper thread.
	sb.poller = poller

	var fd base.Fd

	if !sb.threadSafe {
		fd = sb.mailbox.(*Mailbox).Fd()
	} else {
		sb.Sync.Lock()

		sb.reaperSignaler = new(base.Signaler)
		sb.reaperSignaler.CtorSignaler()
		base.ZmqAssert(sb.reaperSignaler != nil)

		//  Add signaler to the safe mailbox
		fd = sb.reaperSignaler.Fd()
		sb.mailbox.(*MailboxSafe).AddSignaler(sb.reaperSignaler)

		//  Send a signal to make sure reaper handle existing commands
		sb.reaperSignaler.Send()

		sb.Sync.Unlock()
	}

	sb.handle = sb.poller.AddFd(fd, sb)
	sb.poller.SetPollin(sb.handle)

	//  Initialise the termination and check whether it can be deallocated
	//  immediately.
	sb.Terminate()
	sb.CheckDestroy()
}

// ProcessCommands processes commands sent to this socket (if any). If
// timeout is -1, returns only after at least one command was processed. If
// throttle argument is true, commands are processed at most once in a
// predefined time period.
func (sb *SocketBase) ProcessCommands(timeout int, throttle bool) error {
	if timeout == 0 {
		//  If we are asked not to wait, check whether we haven't processed
		//  commands recently, so that we can throttle the new commands.

		//  Get the CPU's tick counter. If 0, the counter is not available.
		tsc := base.ClockRdtsc()

		//  Optimised version of command processing - it doesn't have to check
		//  for incoming commands each time. It does so only if certain time
		//  elapsed since last command processing. Command delay varies
		//  depending on CPU speed: It's ~1ms on 3GHz CPU, ~2ms on 1.5GHz CPU
		//  etc. The optimisation makes sense only on platforms where getting
		//  a timestamp is a very cheap operation (tens of nanoseconds).
		if tsc != 0 && throttle {
			//  Check whether TSC haven't jumped backwards (in case of migration
			//  between CPU cores) and whether certain time have elapsed since
			//  last command processing. If it didn't do nothing.
			if tsc >= sb.lastTsc && tsc-sb.lastTsc <= base.MaxCommandDelay {
				return nil
			}
			sb.lastTsc = tsc
		}
	}

	//  Check whether there are any commands pending for this thread.
	var cmd Command
	err := mailboxRecv(sb.mailbox, &cmd, timeout)

	if err == base.EINTR {
		return err
	}

	//  Process all available commands.
	for err == nil || err == base.EINTR {
		if err == nil {
			cmd.destination.ProcessCommand(&cmd)
		}
		err = mailboxRecv(sb.mailbox, &cmd, 0)
	}

	base.ZmqAssert(err == base.EAGAIN)

	if sb.ctxTerminated {
		return base.ETERM
	}

	return nil
}

//  Handlers for incoming commands.

func (sb *SocketBase) ProcessStop() {
	//  Here, someone have called zmq_ctx_term while the socket was still alive.
	//  We'll remember the fact so that any blocking call is interrupted and any
	//  further attempt to use the socket will return ETERM. The user is still
	//  responsible for calling zmq_close on the socket though!
	sb.monitorSync.Lock()
	defer sb.monitorSync.Unlock()
	sb.StopMonitor(true)

	sb.ctxTerminated = true
}

func (sb *SocketBase) ProcessBind(pipe *Pipe) {
	sb.AttachPipe(pipe, false, false)
}

func (sb *SocketBase) ProcessTerm(linger int) {
	//  Unregister all inproc endpoints associated with this socket.
	//  Doing this we make sure that no new pipes from other sockets (inproc)
	//  will be initiated.
	sb.UnregisterEndpoints(sb)

	//  Ask all attached pipes to terminate.
	for i, size := 0, sb.pipes.Size(); i != size; i++ {
		//  Only inprocs might have a disconnect message set
		sb.pipes.At(i).SendDisconnectMsg()
		sb.pipes.At(i).Terminate(false)
	}
	sb.RegisterTermAcks(sb.pipes.Size())

	//  Continue the termination process immediately.
	sb.Own.ProcessTerm(linger)
}

func (sb *SocketBase) ProcessTermEndpoint(endpoint *string) {
	sb.TermEndpoint(*endpoint)
}

func (sb *SocketBase) ProcessPipeStatsPublish(outboundQueueCount uint64, inboundQueueCount uint64, endpointPair *base.EndpointUriPair) {
	values := [2]uint64{outboundQueueCount, inboundQueueCount}
	sb.Event(endpointPair, values[:], base.ZMQ_EVENT_PIPES_STATS)
}

// QueryPipesStats requests for pipes statistics - will generate a
// ZMQ_EVENT_PIPES_STATS after gathering the data asynchronously. Requires
// event monitoring to be enabled.
//
// There are 2 pipes per connection, and the inbound one _must_ be queried from
// the I/O thread. So ask the outbound pipe, in the application thread, to send
// a message (PipePeerStats) to its peer. The message will carry the outbound
// pipe stats and endpoint, and the reference to the socket object.
// The inbound pipe on the I/O thread will then add its own stats and endpoint,
// and write back a message to the socket object (PipeStatsPublish) which
// will raise an event with the data.
func (sb *SocketBase) QueryPipesStats() error {
	{
		sb.monitorSync.Lock()
		if sb.monitorEvents&base.ZMQ_EVENT_PIPES_STATS == 0 {
			sb.monitorSync.Unlock()
			return base.EINVAL
		}
		sb.monitorSync.Unlock()
	}
	if sb.pipes.Size() == 0 {
		return base.EAGAIN
	}
	for i, size := 0, sb.pipes.Size(); i != size; i++ {
		sb.pipes.At(i).SendStatsToPeer(&sb.Own)
	}

	return nil
}

func (sb *SocketBase) UpdatePipeOptions(option int) {
	if option == base.ZMQ_SNDHWM || option == base.ZMQ_RCVHWM {
		for i, size := 0, sb.pipes.Size(); i != size; i++ {
			sb.pipes.At(i).SetHwms(sb.Options.rcvhwm, sb.Options.sndhwm)
			sb.pipes.At(i).SendHwmsToPeer(sb.Options.sndhwm, sb.Options.rcvhwm)
		}
	}
}

// ProcessDestroy delays actual destruction of the socket.
func (sb *SocketBase) ProcessDestroy() {
	sb.destroyed = true
}

//  Default implementations of the overridable X methods.

func (sb *SocketBase) Xsetsockopt(option int, optval []byte) error {
	return base.EINVAL
}

func (sb *SocketBase) Xgetsockopt(option int, optval []byte, optvallen *int) error {
	return base.EINVAL
}

func (sb *SocketBase) XhasOut() bool {
	return false
}

func (sb *SocketBase) Xsend(msg *Msg) error {
	return base.ENOTSUP
}

func (sb *SocketBase) XhasIn() bool {
	return false
}

func (sb *SocketBase) Xjoin(group string) error {
	return base.ENOTSUP
}

func (sb *SocketBase) Xleave(group string) error {
	return base.ENOTSUP
}

func (sb *SocketBase) Xrecv(msg *Msg) error {
	return base.ENOTSUP
}

func (sb *SocketBase) XreadActivated(pipe *Pipe) {
	base.ZmqAssert(false)
}

func (sb *SocketBase) XwriteActivated(pipe *Pipe) {
	base.ZmqAssert(false)
}

func (sb *SocketBase) Xhiccuped(pipe *Pipe) {
	base.ZmqAssert(false)
}

//  IPollEvents implementation. This interface is used when socket
//  is handled by the poller in the reaper thread.

func (sb *SocketBase) InEvent() {
	//  This function is invoked only once the socket is running in the context
	//  of the reaper thread. Process any commands from other threads/sockets
	//  that may be available at the moment. Ultimately, the socket will
	//  be destroyed.
	{
		if sb.threadSafe {
			sb.Sync.Lock()
		}

		//  If the socket is thread safe we need to unsignal the reaper signaler
		if sb.threadSafe {
			sb.reaperSignaler.Recv()
		}

		sb.ProcessCommands(0, false)

		if sb.threadSafe {
			sb.Sync.Unlock()
		}
	}
	sb.CheckDestroy()
}

func (sb *SocketBase) OutEvent() {
	base.ZmqAssert(false)
}

func (sb *SocketBase) TimerEvent(id int) {
	base.ZmqAssert(false)
}

// CheckDestroy is to be called after processing commands or invoking any
// command handlers explicitly. If required, it will deallocate the socket.
func (sb *SocketBase) CheckDestroy() {
	//  If the object was already marked as destroyed, finish the deallocation.
	if sb.destroyed {
		//  Remove the socket from the reaper's poller.
		sb.poller.RmFd(sb.handle)

		//  Remove the socket from the context.
		sb.DestroySocket(sb)

		//  Notify the reaper about the fact.
		sb.SendReaped()

		//  Deallocate.
		sb.Own.ProcessDestroy()
	}
}

//  IPipeEvents interface implementation.

func (sb *SocketBase) ReadActivated(pipe *Pipe) {
	sb.VSocketBase.XreadActivated(pipe)
}

func (sb *SocketBase) WriteActivated(pipe *Pipe) {
	sb.VSocketBase.XwriteActivated(pipe)
}

func (sb *SocketBase) Hiccuped(pipe *Pipe) {
	if sb.Options.Immediate == 1 {
		pipe.Terminate(false)
	} else {
		// Notify derived sockets of the hiccup
		sb.VSocketBase.Xhiccuped(pipe)
	}
}

func (sb *SocketBase) PipeTerminated(pipe *Pipe) {
	//  Notify the specific socket type about the pipe termination.
	sb.VSocketBase.XpipeTerminated(pipe)

	// Remove pipe from inproc pipes
	sb.inprocs.ErasePipe(pipe)

	//  Remove the pipe from the list of attached pipes and confirm its
	//  termination if we are already shutting down.
	sb.pipes.Erase(pipe)

	// Remove the pipe from endpoints (set it to nil).
	identifier := pipe.EndpointPair().Identifier()
	if identifier != "" {
		range_ := sb.endpoints[identifier]

		for it := range range_ {
			if range_[it].second == pipe {
				range_[it].second = nil
				break
			}
		}
	}

	if sb.IsTerminating() {
		sb.UnregisterTermAck()
	}
}

// Lock locks Sync.
func (sb *SocketBase) Lock() {
	sb.Sync.Lock()
}

// Unlock unlocks Sync.
func (sb *SocketBase) Unlock() {
	sb.Sync.Unlock()
}

// ExtractFlags moves the flags from the message to local variables, to be
// later retrieved by getsockopt.
func (sb *SocketBase) ExtractFlags(msg *Msg) {
	//  Test whether routing_id flag is valid for this socket type.
	if msg.Flags()&MsgRoutingId != 0 {
		base.ZmqAssert(sb.Options.RecvRoutingId)
	}

	//  Remove MORE flag.
	sb.rcvmore = (msg.Flags() & MsgMore) != 0
}

// Monitor starts monitoring the socket events on endpoint; a nil endpoint
// stops the monitor.
func (sb *SocketBase) Monitor(endpoint *string, events uint64, eventVersion int, type_ int) error {
	sb.monitorSync.Lock()
	defer sb.monitorSync.Unlock()

	if sb.ctxTerminated {
		return base.ETERM
	}

	//  Event version 1 supports only first 16 events.
	if eventVersion == 1 && events>>16 != 0 {
		return base.EINVAL
	}

	//  Support deregistering monitoring endpoints as well
	if endpoint == nil {
		sb.StopMonitor(true)
		return nil
	}
	//  Parse endpoint string.
	var protocol string
	var address string
	if err := SocketBaseParseUri(*endpoint, &protocol, &address); err != nil {
		return err
	}
	if err := sb.CheckProtocol(protocol); err != nil {
		return err
	}

	//  Event notification only supported over inproc://
	if protocol != ProtocolNameInproc {
		return base.EPROTONOSUPPORT
	}

	// already monitoring. Stop previous monitor before starting new one.
	if sb.monitorSocket != nil {
		sb.StopMonitor(true)
	}

	// Check if the specified socket type is supported. It must be a
	// one-way socket types that support the SNDMORE flag.
	switch type_ {
	case base.ZMQ_PAIR:
	case base.ZMQ_PUB:
	case base.ZMQ_PUSH:
	default:
		return base.EINVAL
	}

	//  Register events to monitor
	sb.monitorEvents = int64(events)
	sb.Options.monitorEventVersion = eventVersion
	//  Create a monitor socket of the specified type.
	//  The public API is in package zmq, above this one: the monitor
	//  socket is driven through the socket and message methods directly
	//  (here and in MonitorEvent and StopMonitor), whose checks cannot fail
	//  here.
	var err error
	sb.monitorSocket, err = sb.Ctx().CreateSocket(type_)
	if sb.monitorSocket == nil {
		return err
	}

	//  Never block context termination on pending event messages
	linger := 0
	var lingerOptval [4]byte
	binary.NativeEndian.PutUint32(lingerOptval[:], uint32(int32(linger)))
	if err := sb.monitorSocket.Setsockopt(base.ZMQ_LINGER, lingerOptval[:]); err != nil {
		sb.StopMonitor(false)
	}

	//  Spawn the monitor socket endpoint
	err = sb.monitorSocket.Bind(*endpoint)
	if err != nil {
		sb.StopMonitor(false)
	}
	return err
}

func (sb *SocketBase) EventConnected(endpointUriPair *base.EndpointUriPair, fd base.Fd) {
	values := [1]uint64{uint64(fd)}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_CONNECTED)
}

func (sb *SocketBase) EventConnectDelayed(endpointUriPair *base.EndpointUriPair, err error) {
	values := [1]uint64{uint64(base.ErrnoOf(err))}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_CONNECT_DELAYED)
}

func (sb *SocketBase) EventConnectRetried(endpointUriPair *base.EndpointUriPair, interval int) {
	values := [1]uint64{uint64(interval)}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_CONNECT_RETRIED)
}

func (sb *SocketBase) EventListening(endpointUriPair *base.EndpointUriPair, fd base.Fd) {
	values := [1]uint64{uint64(fd)}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_LISTENING)
}

func (sb *SocketBase) EventBindFailed(endpointUriPair *base.EndpointUriPair, err error) {
	values := [1]uint64{uint64(base.ErrnoOf(err))}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_BIND_FAILED)
}

func (sb *SocketBase) EventAccepted(endpointUriPair *base.EndpointUriPair, fd base.Fd) {
	values := [1]uint64{uint64(fd)}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_ACCEPTED)
}

func (sb *SocketBase) EventAcceptFailed(endpointUriPair *base.EndpointUriPair, err error) {
	values := [1]uint64{uint64(base.ErrnoOf(err))}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_ACCEPT_FAILED)
}

func (sb *SocketBase) EventClosed(endpointUriPair *base.EndpointUriPair, fd base.Fd) {
	values := [1]uint64{uint64(fd)}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_CLOSED)
}

func (sb *SocketBase) EventCloseFailed(endpointUriPair *base.EndpointUriPair, err error) {
	values := [1]uint64{uint64(base.ErrnoOf(err))}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_CLOSE_FAILED)
}

func (sb *SocketBase) EventDisconnected(endpointUriPair *base.EndpointUriPair, fd base.Fd) {
	values := [1]uint64{uint64(fd)}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_DISCONNECTED)
}

func (sb *SocketBase) EventHandshakeFailedNoDetail(endpointUriPair *base.EndpointUriPair, err error) {
	values := [1]uint64{uint64(base.ErrnoOf(err))}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL)
}

func (sb *SocketBase) EventHandshakeFailedProtocol(endpointUriPair *base.EndpointUriPair, err int) {
	values := [1]uint64{uint64(err)}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL)
}

func (sb *SocketBase) EventHandshakeFailedAuth(endpointUriPair *base.EndpointUriPair, err int) {
	values := [1]uint64{uint64(err)}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_HANDSHAKE_FAILED_AUTH)
}

func (sb *SocketBase) EventHandshakeSucceeded(endpointUriPair *base.EndpointUriPair, err int) {
	values := [1]uint64{uint64(err)}
	sb.Event(endpointUriPair, values[:], base.ZMQ_EVENT_HANDSHAKE_SUCCEEDED)
}

// Event tests if event should be sent and then dispatches it.
func (sb *SocketBase) Event(endpointUriPair *base.EndpointUriPair, values []uint64, type_ uint64) {
	sb.monitorSync.Lock()
	defer sb.monitorSync.Unlock()
	if uint64(sb.monitorEvents)&type_ != 0 {
		sb.MonitorEvent(type_, values, endpointUriPair)
	}
}

// MonitorEvent sends a monitor event (socket event data dispatch).
func (sb *SocketBase) MonitorEvent(event uint64, values []uint64, endpointUriPair *base.EndpointUriPair) {
	// this is a private method which is only called from
	// contexts where the monitorSync mutex has been locked before

	if sb.monitorSocket != nil {
		var msg Msg

		switch sb.Options.monitorEventVersion {
		case 1:
			//  The API should not allow to activate unsupported events
			base.ZmqAssert(event <= math.MaxUint16)
			//  v1 only allows one value
			base.ZmqAssert(len(values) == 1)
			base.ZmqAssert(values[0] <= math.MaxUint32)

			//  Send event and value in first frame
			event16 := uint16(event)
			value := uint32(values[0])
			msg.InitSize(2 + 4)
			data := msg.Data()
			binary.NativeEndian.PutUint16(data[0:], event16)
			binary.NativeEndian.PutUint32(data[2:], value)
			sb.monitorSocket.Send(&msg, base.ZMQ_SNDMORE)

			endpointUri := endpointUriPair.Identifier()

			//  Send address in second frame
			msg.InitSize(len(endpointUri))
			copy(msg.Data(), endpointUri)
			sb.monitorSocket.Send(&msg, 0)
		case 2:
			//  Send event in first frame (64bit unsigned)
			msg.InitSize(8)
			binary.NativeEndian.PutUint64(msg.Data(), event)
			sb.monitorSocket.Send(&msg, base.ZMQ_SNDMORE)

			//  Send number of values that will follow in second frame
			valuesCount := uint64(len(values))
			msg.InitSize(8)
			binary.NativeEndian.PutUint64(msg.Data(), valuesCount)
			sb.monitorSocket.Send(&msg, base.ZMQ_SNDMORE)

			//  Send values in third-Nth frames (64bit unsigned)
			for i := uint64(0); i < valuesCount; i++ {
				msg.InitSize(8)
				binary.NativeEndian.PutUint64(msg.Data(), values[i])
				sb.monitorSocket.Send(&msg, base.ZMQ_SNDMORE)
			}

			//  Send local endpoint URI in second-to-last frame (string)
			msg.InitSize(len(endpointUriPair.Local))
			copy(msg.Data(), endpointUriPair.Local)
			sb.monitorSocket.Send(&msg, base.ZMQ_SNDMORE)

			//  Send remote endpoint URI in last frame (string)
			msg.InitSize(len(endpointUriPair.Remote))
			copy(msg.Data(), endpointUriPair.Remote)
			sb.monitorSocket.Send(&msg, 0)
		}
	}
}

// StopMonitor: monitor socket cleanup.
func (sb *SocketBase) StopMonitor(sendMonitorStoppedEvent bool) {
	// this is a private method which is only called from
	// contexts where the monitorSync mutex has been locked before

	if sb.monitorSocket != nil {
		if (sb.monitorEvents&base.ZMQ_EVENT_MONITOR_STOPPED != 0) &&
			sendMonitorStoppedEvent {
			values := [1]uint64{0}
			endpointUriPair := base.NewEndpointUriPair("", "", base.EndpointTypeNone)
			sb.MonitorEvent(base.ZMQ_EVENT_MONITOR_STOPPED, values[:],
				&endpointUriPair)
		}
		sb.monitorSocket.Close()
		sb.monitorSocket = nil
		sb.monitorEvents = 0
	}
}

func (sb *SocketBase) IsDisconnected() bool {
	return sb.disconnected
}

// RoutingSocketBaseOutPipe is an outbound pipe of a RoutingSocketBase and
// whether it is active.
type RoutingSocketBaseOutPipe struct {
	Pipe   *Pipe
	Active bool
}

// RoutingSocketBase is the base of the socket types that route messages by
// peer routing id.
type RoutingSocketBase struct {
	SocketBase

	//  Outbound pipes indexed by the peer IDs. The key is
	//  string(routingId.Data()); the entries are stored by pointer so that
	//  LookupOutPipe can hand out a pointer to the stored entry.
	outPipes map[string]*RoutingSocketBaseOutPipe

	// Next assigned name on a zmq_connect() call used by ROUTER and STREAM socket types
	connectRoutingId string
}

func (rsb *RoutingSocketBase) CtorRoutingSocketBase(parent *Ctx, tid uint32, sid int) {
	rsb.SocketBase.CtorSocketBase(parent, tid, sid, false)
	rsb.outPipes = make(map[string]*RoutingSocketBaseOutPipe)
}

func (rsb *RoutingSocketBase) Delete() {
	base.ZmqAssert(len(rsb.outPipes) == 0)

	rsb.SocketBase.Delete()
}

//  methods from SocketBase

func (rsb *RoutingSocketBase) Xsetsockopt(option int, optval []byte) error {
	switch option {
	case base.ZMQ_CONNECT_ROUTING_ID:
		// TODO why isn't it possible to set an empty connect_routing_id
		//   (which is the default value)
		if optval != nil && len(optval) != 0 {
			rsb.connectRoutingId = string(optval)
			return nil
		}
	}
	return base.EINVAL
}

func (rsb *RoutingSocketBase) XwriteActivated(pipe *Pipe) {
	var it *RoutingSocketBaseOutPipe
	for _, outPipe := range rsb.outPipes {
		if outPipe.Pipe == pipe {
			it = outPipe
			break
		}
	}

	base.ZmqAssert(it != nil)
	base.ZmqAssert(!it.Active)
	it.Active = true
}

//  own methods

func (rsb *RoutingSocketBase) ExtractConnectRoutingId() string {
	res := rsb.connectRoutingId
	rsb.connectRoutingId = ""
	return res
}

func (rsb *RoutingSocketBase) ConnectRoutingIdIsSet() bool {
	return rsb.connectRoutingId != ""
}

func (rsb *RoutingSocketBase) AddOutPipe(routingId base.Blob, pipe *Pipe) {
	//  Add the record into output pipes lookup table
	outpipe := &RoutingSocketBaseOutPipe{pipe, true}
	_, found := rsb.outPipes[string(routingId.Data())]
	ok := !found
	if ok {
		rsb.outPipes[string(routingId.Data())] = outpipe
	}
	base.ZmqAssert(ok)
}

func (rsb *RoutingSocketBase) HasOutPipe(routingId *base.Blob) bool {
	_, found := rsb.outPipes[string(routingId.Data())]
	return found
}

// LookupOutPipe returns nil if there is no pipe for the routing id.
func (rsb *RoutingSocketBase) LookupOutPipe(routingId *base.Blob) *RoutingSocketBaseOutPipe {
	it, found := rsb.outPipes[string(routingId.Data())]
	if !found {
		return nil
	}
	return it
}

func (rsb *RoutingSocketBase) EraseOutPipe(pipe *Pipe) {
	erased := 0
	if _, found := rsb.outPipes[string(pipe.RoutingId().Data())]; found {
		delete(rsb.outPipes, string(pipe.RoutingId().Data()))
		erased = 1
	}
	base.ZmqAssert(erased != 0)
}

func (rsb *RoutingSocketBase) TryEraseOutPipe(routingId *base.Blob) RoutingSocketBaseOutPipe {
	it, found := rsb.outPipes[string(routingId.Data())]
	res := RoutingSocketBaseOutPipe{nil, false}
	if found {
		res = *it
		delete(rsb.outPipes, string(routingId.Data()))
	}
	return res
}

// AnyOfOutPipes reports whether func_ returns true for any outbound pipe.
func (rsb *RoutingSocketBase) AnyOfOutPipes(func_ func(pipe *Pipe) bool) bool {
	res := false
	for _, it := range rsb.outPipes {
		if res {
			break
		}
		if func_(it.Pipe) {
			res = true
		}
	}

	return res
}

// isalnum stands in for the libc isalnum, in the "C" locale.
func isalnum(c byte) bool {
	return ip.Isalpha(c) || isdigit(c)
}

// isdigit stands in for the libc isdigit.
func isdigit(c byte) bool {
	return c >= '0' && c <= '9'
}

// isxdigit stands in for the libc isxdigit.
func isxdigit(c byte) bool {
	return isdigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}
