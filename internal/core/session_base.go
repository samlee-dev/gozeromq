package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// ISessionBase holds the overridable methods of SessionBase.
type ISessionBase interface {
	IOwn
	IPollEvents

	//  Following functions are the interface exposed towards the engine.
	Reset()

	//  Delivers a message. Returns nil if successful; an error otherwise.
	//  The function takes ownership of the message.
	PushMsg(msg *Msg) error

	//  Fetches a message. Returns nil if successful; an error otherwise.
	//  The caller is responsible for freeing the message when no
	//  longer used.
	PullMsg(msg *Msg) error
}

// SessionBaseLingerTimerId is the ID of the linger timer.
const SessionBaseLingerTimerId = 0x20

// SessionBase is the session between a socket and an engine: it moves
// messages between the socket's pipe and the engine. It also implements
// IPipeEvents.
type SessionBase struct {
	Own
	IoObject

	//  The most derived object; overridable methods are called through it.
	VSessionBase ISessionBase

	//  If true, this session (re)connects to the peer. Otherwise, it's
	//  a transient session created by the listener.
	active bool

	//  Pipe connecting the session to its socket.
	pipe *Pipe

	//  Pipe used to exchange messages with ZAP socket.
	zapPipe *Pipe

	//  This set is added to with pipes we are disconnecting, but haven't yet completed
	terminatingPipes map[*Pipe]struct{}

	//  This flag is true if the remainder of the message being processed
	//  is still in the in pipe.
	incompleteIn bool

	//  True if termination have been suspended to push the pending
	//  messages to the network.
	pending bool

	//  The protocol I/O engine connected to the session.
	engine IEngine

	//  The socket the session belongs to.
	socket *SocketBase

	//  I/O thread the session is living in. It will be used to plug in
	//  the engines into the same thread.
	ioThread *IoThread

	//  True is linger timer is running.
	hasLingerTimer bool

	//  Protocol and address to use when connecting.
	addr *Address

	//  TLS hostname to verify the wss peer against (ZMQ_WSS_HOSTNAME).
	wssHostname string
}

// SetVirtualSessionBase records the most derived object.
func (sb *SessionBase) SetVirtualSessionBase(v ISessionBase) {
	sb.VSessionBase = v
	sb.Own.SetVirtualOwn(v)
	sb.IoObject.SetVirtualIoObject(v)
}

// SessionBaseCreate creates a session of the particular type. It returns the
// embedded SessionBase of whichever session type it creates, or nil for an
// invalid socket type (every caller asserts the result).
func SessionBaseCreate(ioThread *IoThread, active bool, socket *SocketBase, options *Options, addr *Address) *SessionBase {
	var s *SessionBase
	switch options.Type {
	case base.ZMQ_REQ, base.ZMQ_RADIO, base.ZMQ_DISH:
		//  The sessions of these types are in the packages of their socket
		//  types, which import this one, so they register their constructors
		//  (see RegisterSessionType).
		s = sessionBaseTypes[int(options.Type)](ioThread, active, socket, options, addr)
	case base.ZMQ_DEALER,
		base.ZMQ_REP,
		base.ZMQ_ROUTER,
		base.ZMQ_PUB,
		base.ZMQ_XPUB,
		base.ZMQ_SUB,
		base.ZMQ_XSUB,
		base.ZMQ_PUSH,
		base.ZMQ_PULL,
		base.ZMQ_PAIR,
		base.ZMQ_STREAM,
		base.ZMQ_SERVER,
		base.ZMQ_CLIENT,
		base.ZMQ_GATHER,
		base.ZMQ_SCATTER,
		base.ZMQ_DGRAM,
		base.ZMQ_PEER,
		base.ZMQ_CHANNEL:
		if options.CanSendHelloMsg && len(options.helloMsg) > 0 {
			s = &NewHelloMsgSession(ioThread, active, socket, options, addr).SessionBase
		} else {
			s = NewSessionBase(ioThread, active, socket, options, addr)
		}

	default:
		//  errno = EINVAL
		return nil
	}
	return s
}

// The connecters and the udp engine are in packages that import this one,
// so StartConnecting cannot name their types: they register their
// constructors here instead.
var (
	sessionBaseConnecters     = map[string]func(ioThread *IoThread, session *SessionBase, options *Options, addr *Address, delayedStart bool) *Own{}
	sessionBaseSocksConnecter func(ioThread *IoThread, session *SessionBase, options *Options, addr *Address, proxyAddr *Address, delayedStart bool) ISocksConnecter
	sessionBaseUdpEngine      func(options *Options) IUdpEngine
	sessionBaseWsConnecter    func(ioThread *IoThread, session *SessionBase, options *Options, addr *Address, delayedStart bool, wss bool, tlsHostname string) *Own
)

// ISocksConnecter is what StartConnecting needs of the SOCKS connecter.
type ISocksConnecter interface {
	GetOwn() *Own
	SetAuthMethodBasic(username string, password string)
}

// IUdpEngine is what StartConnecting needs of the UDP engine.
type IUdpEngine interface {
	IEngine
	Init(address *Address, send bool, recv bool) error
}

// RegisterConnecter records the constructor of the connecter of the
// transport protocol ("tcp", "ipc"), for StartConnecting.
func RegisterConnecter(protocol string, create func(ioThread *IoThread, session *SessionBase, options *Options, addr *Address, delayedStart bool) *Own) {
	sessionBaseConnecters[protocol] = create
}

// RegisterWsConnecter records the constructor of the WebSocket connecter, for both
// ws and wss: unlike the other connecters it takes the wss flag and the TLS
// hostname.
func RegisterWsConnecter(create func(ioThread *IoThread, session *SessionBase, options *Options, addr *Address, delayedStart bool, wss bool, tlsHostname string) *Own) {
	sessionBaseWsConnecter = create
}

// RegisterSocksConnecter records the constructor of the SOCKS connecter.
func RegisterSocksConnecter(create func(ioThread *IoThread, session *SessionBase, options *Options, addr *Address, proxyAddr *Address, delayedStart bool) ISocksConnecter) {
	sessionBaseSocksConnecter = create
}

// RegisterUdpEngine records the constructor of the UDP engine.
func RegisterUdpEngine(create func(options *Options) IUdpEngine) {
	sessionBaseUdpEngine = create
}

// sessionBaseTypes holds the constructors of the session types specific to
// a socket type, filled by RegisterSessionType. See SessionBaseCreate.
var sessionBaseTypes = map[int]func(ioThread *IoThread, active bool, socket *SocketBase, options *Options, addr *Address) *SessionBase{}

// RegisterSessionType records the constructor of the session type used by
// the sockets of type type_, for SessionBaseCreate.
func RegisterSessionType(type_ int, create func(ioThread *IoThread, active bool, socket *SocketBase, options *Options, addr *Address) *SessionBase) {
	sessionBaseTypes[type_] = create
}

// NewSessionBase allocates a plain session. Use SessionBaseCreate, which
// picks the session type for the socket type.
func NewSessionBase(ioThread *IoThread, active bool, socket *SocketBase, options *Options, addr *Address) *SessionBase {
	sb := &SessionBase{}
	sb.CtorSessionBase(ioThread, active, socket, options, addr)
	return sb
}

func (sb *SessionBase) CtorSessionBase(ioThread *IoThread, active bool, socket *SocketBase, options *Options, addr *Address) {
	sb.Own.CtorOwnIoThread(ioThread, options)
	sb.IoObject.CtorIoObject(ioThread)
	sb.SetVirtualSessionBase(sb)
	sb.active = active
	sb.pipe = nil
	sb.zapPipe = nil
	sb.terminatingPipes = make(map[*Pipe]struct{})
	sb.incompleteIn = false
	sb.pending = false
	sb.engine = nil
	sb.socket = socket
	sb.ioThread = ioThread
	sb.hasLingerTimer = false
	sb.addr = addr
	sb.wssHostname = options.WssHostname
}

func (sb *SessionBase) Endpoint() *base.EndpointUriPair {
	return sb.engine.Endpoint()
}

func (sb *SessionBase) Delete() {
	base.ZmqAssert(sb.pipe == nil)
	base.ZmqAssert(sb.zapPipe == nil)

	//  If there's still a pending linger timer, remove it.
	if sb.hasLingerTimer {
		sb.CancelTimer(SessionBaseLingerTimerId)
		sb.hasLingerTimer = false
	}

	//  Close the engine.
	if sb.engine != nil {
		sb.engine.Terminate()
	}

	//  The address is nil for the sessions created by a listener.
	if sb.addr != nil {
		sb.addr.Delete()
		sb.addr = nil
	}

	sb.IoObject.Delete()
	sb.Own.Delete()
}

// AttachPipe is to be used once only, when creating the session.
func (sb *SessionBase) AttachPipe(pipe *Pipe) {
	base.ZmqAssert(!sb.IsTerminating())
	base.ZmqAssert(sb.pipe == nil)
	base.ZmqAssert(pipe != nil)
	sb.pipe = pipe
	sb.pipe.SetEventSink(sb)
}

// PullMsg fetches a message. Returns nil if successful; an error otherwise.
// The caller is responsible for freeing the message when no
// longer used.
func (sb *SessionBase) PullMsg(msg *Msg) error {
	if sb.pipe == nil || !sb.pipe.Read(msg) {
		return base.EAGAIN
	}

	sb.incompleteIn = (msg.Flags() & MsgMore) != 0

	return nil
}

// PushMsg delivers a message. Returns nil if successful; an error otherwise.
// The function takes ownership of the message.
func (sb *SessionBase) PushMsg(msg *Msg) error {
	//  pass subscribe/cancel to the sockets
	if (msg.Flags()&MsgCommand) != 0 && !msg.IsSubscribe() &&
		!msg.IsCancel() {
		return nil
	}
	if sb.pipe != nil && sb.pipe.Write(msg) {
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
		return nil
	}

	return base.EAGAIN
}

// ReadZapMsg receives message from ZAP socket.
// Returns nil on success; an error otherwise.
// The caller is responsible for freeing the message.
func (sb *SessionBase) ReadZapMsg(msg *Msg) error {
	if sb.zapPipe == nil {
		return base.ENOTCONN
	}

	if !sb.zapPipe.Read(msg) {
		return base.EAGAIN
	}

	return nil
}

// WriteZapMsg sends message to ZAP socket.
// Returns nil on success; an error otherwise.
// The function takes ownership of the message.
func (sb *SessionBase) WriteZapMsg(msg *Msg) error {
	if sb.zapPipe == nil || !sb.zapPipe.Write(msg) {
		return base.ENOTCONN
	}

	if (msg.Flags() & MsgMore) == 0 {
		sb.zapPipe.Flush()
	}

	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)
	return nil
}

//  Following functions are the interface exposed towards the engine.

func (sb *SessionBase) Reset() {
}

func (sb *SessionBase) Flush() {
	if sb.pipe != nil {
		sb.pipe.Flush()
	}
}

func (sb *SessionBase) Rollback() {
	if sb.pipe != nil {
		sb.pipe.Rollback()
	}
}

// CleanPipes removes any half processed messages. Flush unflushed messages.
// Call this function when engine disconnect to get rid of leftovers.
func (sb *SessionBase) CleanPipes() {
	base.ZmqAssert(sb.pipe != nil)

	//  Get rid of half-processed messages in the out pipe. Flush any
	//  unflushed messages upstream.
	sb.pipe.Rollback()
	sb.pipe.Flush()

	//  Remove any half-read message from the in pipe.
	for sb.incompleteIn {
		var msg Msg
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
		err := sb.VSessionBase.PullMsg(&msg)
		base.NoError(err)
		err = msg.Close()
		base.NoError(err)
	}
}

//  IPipeEvents interface implementation.

func (sb *SessionBase) PipeTerminated(pipe *Pipe) {
	// Drop the reference to the deallocated pipe if required.
	_, terminatingPipesCount := sb.terminatingPipes[pipe]
	base.ZmqAssert(pipe == sb.pipe || pipe == sb.zapPipe ||
		terminatingPipesCount)

	if pipe == sb.pipe {
		// If this is our current pipe, remove it
		sb.pipe = nil
		if sb.hasLingerTimer {
			sb.CancelTimer(SessionBaseLingerTimerId)
			sb.hasLingerTimer = false
		}
	} else if pipe == sb.zapPipe {
		sb.zapPipe = nil
	} else {
		// Remove the pipe from the detached pipes set
		delete(sb.terminatingPipes, pipe)
	}

	if !sb.IsTerminating() && sb.Options.RawSocket {
		if sb.engine != nil {
			sb.engine.Terminate()
			sb.engine = nil
		}
		sb.Terminate()
	}

	//  If we are waiting for pending messages to be sent, at this point
	//  we are sure that there will be no more messages and we can proceed
	//  with termination safely.
	if sb.pending && sb.pipe == nil && sb.zapPipe == nil &&
		len(sb.terminatingPipes) == 0 {
		sb.pending = false
		sb.Own.ProcessTerm(0)
	}
}

func (sb *SessionBase) ReadActivated(pipe *Pipe) {
	// Skip activating if we're detaching this pipe
	if pipe != sb.pipe && pipe != sb.zapPipe {
		_, terminatingPipesCount := sb.terminatingPipes[pipe]
		base.ZmqAssert(terminatingPipesCount)
		return
	}

	if sb.engine == nil {
		if sb.pipe != nil {
			sb.pipe.CheckRead()
		}
		return
	}

	if pipe == sb.pipe {
		sb.engine.RestartOutput()
	} else {
		// i.e. pipe == sb.zapPipe
		sb.engine.ZapMsgAvailable()
	}
}

func (sb *SessionBase) WriteActivated(pipe *Pipe) {
	// Skip activating if we're detaching this pipe
	if sb.pipe != pipe {
		_, terminatingPipesCount := sb.terminatingPipes[pipe]
		base.ZmqAssert(terminatingPipesCount)
		return
	}

	if sb.engine != nil {
		sb.engine.RestartInput()
	}
}

func (sb *SessionBase) Hiccuped(pipe *Pipe) {
	//  Hiccups are always sent from session to socket, not the other
	//  way round.
	base.ZmqAssert(false)
}

func (sb *SessionBase) Socket() *SocketBase {
	return sb.socket
}

//  Handlers for incoming commands.

func (sb *SessionBase) ProcessPlug() {
	if sb.active {
		sb.StartConnecting(false)
	}
}

// ZapConnect can return nil on success or ECONNREFUSED if ZAP
// is not setup (IE: inproc://zeromq.zap.01 does not exist in the same context)
// or it aborts on any other error. In other words, either ZAP is not
// configured or if it is configured it MUST be configured correctly and it
// MUST work, otherwise authentication cannot be guaranteed and it would be a
// security flaw.
func (sb *SessionBase) ZapConnect() error {
	if sb.zapPipe != nil {
		return nil
	}

	peer, _ := sb.FindEndpoint("inproc://zeromq.zap.01")
	if peer.socket == nil {
		return base.ECONNREFUSED
	}
	base.ZmqAssert(peer.options.Type == base.ZMQ_REP || peer.options.Type == base.ZMQ_ROUTER ||
		peer.options.Type == base.ZMQ_SERVER)

	//  Create a bi-directional pipe that will connect
	//  session with zap socket.
	parents := [2]*Object{&sb.Object, &peer.socket.Object}
	newPipes := [2]*Pipe{nil, nil}
	hwms := [2]int{0, 0}
	conflates := [2]bool{false, false}
	rc := Pipepair(parents, &newPipes, hwms, conflates)
	base.ErrnoAssert(rc == 0, nil)

	//  Attach local end of the pipe to this socket object.
	sb.zapPipe = newPipes[0]
	sb.zapPipe.SetNodelay()
	sb.zapPipe.SetEventSink(sb)

	sb.SendBind(&peer.socket.Own, newPipes[1], false)

	//  Send empty routing id if required by the peer.
	if peer.options.RecvRoutingId {
		var id Msg
		rc = id.Init()
		base.ErrnoAssert(rc == 0, nil)
		id.SetFlags(MsgRoutingId)
		ok := sb.zapPipe.Write(&id)
		base.ZmqAssert(ok)
		sb.zapPipe.Flush()
	}

	return nil
}

func (sb *SessionBase) ZapEnabled() bool {
	return sb.Options.Mechanism != base.ZMQ_NULL || len(sb.Options.ZapDomain) != 0
}

func (sb *SessionBase) ProcessAttach(engine IEngine) {
	base.ZmqAssert(engine != nil)
	base.ZmqAssert(sb.engine == nil)
	sb.engine = engine

	if !engine.HasHandshakeStage() {
		sb.EngineReady()
	}

	//  Plug in the engine.
	sb.engine.Plug(sb.ioThread, sb)
}

func (sb *SessionBase) EngineReady() {
	//  Create the pipe if it does not exist yet.
	if sb.pipe == nil && !sb.IsTerminating() {
		parents := [2]*Object{&sb.Object, &sb.socket.Object}
		pipes := [2]*Pipe{nil, nil}

		conflate := GetEffectiveConflateOption(&sb.Options)

		var hwms [2]int
		if conflate {
			hwms[0] = -1
			hwms[1] = -1
		} else {
			hwms[0] = sb.Options.rcvhwm
			hwms[1] = sb.Options.sndhwm
		}
		conflates := [2]bool{conflate, conflate}
		rc := Pipepair(parents, &pipes, hwms, conflates)
		base.ErrnoAssert(rc == 0, nil)

		//  Plug the local end of the pipe.
		pipes[0].SetEventSink(sb)

		//  Remember the local end of the pipe.
		base.ZmqAssert(sb.pipe == nil)
		sb.pipe = pipes[0]

		//  The endpoints strings are not set on bind, set them here so that
		//  events can use them.
		pipes[0].SetEndpointPair(*sb.engine.Endpoint())
		pipes[1].SetEndpointPair(*sb.engine.Endpoint())

		//  Ask socket to plug into the remote end of the pipe.
		sb.SendBind(&sb.socket.Own, pipes[1], true)
	}
}

func (sb *SessionBase) EngineError(handshaked bool, reason IEngineErrorReason) {
	//  Engine is dead. Let's forget about it.
	sb.engine = nil

	//  Remove any half-done messages from the pipes.
	if sb.pipe != nil {
		sb.CleanPipes()

		//  Only send disconnect message if socket was accepted and handshake was completed
		if !sb.active && handshaked && sb.Options.CanRecvDisconnectMsg &&
			len(sb.Options.disconnectMsg) != 0 {
			sb.pipe.SetDisconnectMsg(sb.Options.disconnectMsg)
			sb.pipe.SendDisconnectMsg()
		}

		//  Only send hiccup message if socket was connected and handshake was completed
		if sb.active && handshaked && sb.Options.CanRecvHiccupMsg &&
			len(sb.Options.hiccupMsg) != 0 {
			sb.pipe.SendHiccupMsg(sb.Options.hiccupMsg)
		}
	}

	base.ZmqAssert(reason == IEngineConnectionError ||
		reason == IEngineTimeoutError ||
		reason == IEngineProtocolError)

	switch reason {
	case IEngineTimeoutError:
		/* FALLTHROUGH */
		fallthrough
	case IEngineConnectionError:
		if sb.active {
			sb.Reconnect()
			break
		}
		fallthrough

	case IEngineProtocolError:
		if sb.pending {
			if sb.pipe != nil {
				sb.pipe.Terminate(false)
			}
			if sb.zapPipe != nil {
				sb.zapPipe.Terminate(false)
			}
		} else {
			sb.Terminate()
		}
	}

	//  Just in case there's only a delimiter in the pipe.
	if sb.pipe != nil {
		sb.pipe.CheckRead()
	}

	if sb.zapPipe != nil {
		sb.zapPipe.CheckRead()
	}
}

func (sb *SessionBase) ProcessTerm(linger int) {
	base.ZmqAssert(!sb.pending)

	//  If the termination of the pipe happens before the term command is
	//  delivered there's nothing much to do. We can proceed with the
	//  standard termination immediately.
	if sb.pipe == nil && sb.zapPipe == nil && len(sb.terminatingPipes) == 0 {
		sb.Own.ProcessTerm(0)
		return
	}

	sb.pending = true

	if sb.pipe != nil {
		//  If there's finite linger value, delay the termination.
		//  If linger is infinite (negative) we don't even have to set
		//  the timer.
		if linger > 0 {
			base.ZmqAssert(!sb.hasLingerTimer)
			sb.AddTimer(linger, SessionBaseLingerTimerId)
			sb.hasLingerTimer = true
		}

		//  Start pipe termination process. Delay the termination till all messages
		//  are processed in case the linger time is non-zero.
		sb.pipe.Terminate(linger != 0)

		//  TODO: Should this go into Pipe.Terminate ?
		//  In case there's no engine and there's only delimiter in the
		//  pipe it wouldn't be ever read. Thus we check for it explicitly.
		if sb.engine == nil {
			sb.pipe.CheckRead()
		}
	}

	if sb.zapPipe != nil {
		sb.zapPipe.Terminate(false)
	}
}

//  IPollEvents handlers.

func (sb *SessionBase) TimerEvent(id int) {
	//  Linger period expired. We can proceed with termination even though
	//  there are still pending messages to be sent.
	base.ZmqAssert(id == SessionBaseLingerTimerId)
	sb.hasLingerTimer = false

	//  Ask pipe to terminate even though there may be pending messages in it.
	base.ZmqAssert(sb.pipe != nil)
	sb.pipe.Terminate(false)
}

func (sb *SessionBase) ProcessConnFailed() {
	ep := new(string)
	*ep, _ = sb.addr.ToString()
	sb.SendTermEndpoint(&sb.socket.Own, ep)
}

func (sb *SessionBase) Reconnect() {
	//  For delayed connect situations, terminate the pipe
	//  and reestablish later on
	// TODO(port): pgm / epgm / norm protocols are excluded here too (ZMQ_HAVE_OPENPGM, ZMQ_HAVE_NORM)
	if sb.pipe != nil && sb.Options.Immediate == 1 &&
		sb.addr.Protocol != ProtocolNameUdp {
		sb.pipe.Hiccup()
		sb.pipe.Terminate(false)
		sb.terminatingPipes[sb.pipe] = struct{}{}
		sb.pipe = nil

		if sb.hasLingerTimer {
			sb.CancelTimer(SessionBaseLingerTimerId)
			sb.hasLingerTimer = false
		}
	}

	sb.VSessionBase.Reset()

	//  Reconnect.
	if sb.Options.ReconnectIvl > 0 {
		sb.StartConnecting(true)
	} else {
		ep := new(string)
		*ep, _ = sb.addr.ToString()
		sb.SendTermEndpoint(&sb.socket.Own, ep)
	}

	//  For subscriber sockets we hiccup the inbound pipe, which will cause
	//  the socket object to resend all the subscriptions.
	if sb.pipe != nil &&
		(sb.Options.Type == base.ZMQ_SUB || sb.Options.Type == base.ZMQ_XSUB ||
			sb.Options.Type == base.ZMQ_DISH) {
		sb.pipe.Hiccup()
	}
}

func (sb *SessionBase) StartConnecting(wait bool) {
	base.ZmqAssert(sb.active)

	//  Choose I/O thread to run connecter in. Given that we are already
	//  running in an I/O thread, there must be at least one available.
	ioThread := sb.ChooseIoThread(sb.Options.Affinity)
	base.ZmqAssert(ioThread != nil)

	//  Create the connecter object.
	var connecter *Own
	if sb.addr.Protocol == ProtocolNameTcp {
		if len(sb.Options.socksProxyAddress) != 0 {
			proxyAddress := NewAddress(ProtocolNameTcp, sb.Options.socksProxyAddress,
				sb.Ctx())
			socksConnecter := sessionBaseSocksConnecter(
				ioThread, sb, &sb.Options, sb.addr, proxyAddress, wait)
			connecter = socksConnecter.GetOwn()
			if len(sb.Options.socksProxyUsername) != 0 {
				socksConnecter.SetAuthMethodBasic(sb.Options.socksProxyUsername,
					sb.Options.socksProxyPassword)
			}
		} else {
			connecter = sessionBaseConnecters[ProtocolNameTcp](ioThread, sb, &sb.Options, sb.addr, wait)
		}
	} else if sb.addr.Protocol == ProtocolNameIpc {
		connecter = sessionBaseConnecters[ProtocolNameIpc](ioThread, sb, &sb.Options, sb.addr, wait)
	}
	// TODO(port): tipc connecter
	// TODO(port): vmci connecter
	if sb.addr.Protocol == ProtocolNameWs {
		connecter = sessionBaseWsConnecter(ioThread, sb, &sb.Options, sb.addr, wait, false, "")
	} else if sb.addr.Protocol == ProtocolNameWss {
		connecter = sessionBaseWsConnecter(ioThread, sb, &sb.Options, sb.addr, wait, true, sb.wssHostname)
	}
	if connecter != nil {
		sb.LaunchChild(connecter)
		return
	}

	if sb.addr.Protocol == ProtocolNameUdp {
		base.ZmqAssert(sb.Options.Type == base.ZMQ_DISH || sb.Options.Type == base.ZMQ_RADIO ||
			sb.Options.Type == base.ZMQ_DGRAM)

		engine := sessionBaseUdpEngine(&sb.Options)

		recv := false
		send := false

		if sb.Options.Type == base.ZMQ_RADIO {
			send = true
			recv = false
		} else if sb.Options.Type == base.ZMQ_DISH {
			send = false
			recv = true
		} else if sb.Options.Type == base.ZMQ_DGRAM {
			send = true
			recv = true
		}

		err := engine.Init(sb.addr, send, recv)
		base.NoError(err)

		sb.SendAttach(sb, engine, true)

		return
	}

	// TODO(port): pgm sender / receiver (pgm, epgm)

	// TODO(port): norm engine (norm)

	base.ZmqAssert(false)
}

// HelloMsgSession is a session that sends the hello message first after
// each (re)connection.
type HelloMsgSession struct {
	SessionBase

	newPipe bool
}

func NewHelloMsgSession(ioThread *IoThread, connect bool, socket *SocketBase, options *Options, addr *Address) *HelloMsgSession {
	hms := &HelloMsgSession{}
	hms.CtorHelloMsgSession(ioThread, connect, socket, options, addr)
	return hms
}

func (hms *HelloMsgSession) CtorHelloMsgSession(ioThread *IoThread, connect bool, socket *SocketBase, options *Options, addr *Address) {
	hms.SessionBase.CtorSessionBase(ioThread, connect, socket, options, addr)
	hms.SetVirtualSessionBase(hms)
	hms.newPipe = true
}

func (hms *HelloMsgSession) Delete() {
	hms.SessionBase.Delete()
}

//  Overrides of the functions from SessionBase.

func (hms *HelloMsgSession) PullMsg(msg *Msg) error {
	if hms.newPipe {
		hms.newPipe = false

		err := msg.InitBuffer(hms.Options.helloMsg)
		base.NoError(err)

		return nil
	}

	return hms.SessionBase.PullMsg(msg)
}

func (hms *HelloMsgSession) Reset() {
	hms.SessionBase.Reset()
	hms.newPipe = true
}
