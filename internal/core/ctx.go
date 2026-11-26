package core

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"

	"github.com/samlee-dev/gozeromq/internal/base"
)

const (
	zmqCtxTagValueGood = 0xabadcafe
	zmqCtxTagValueBad  = 0xdeadbeef
)

func clippedMaxsocket(maxRequested int) int {
	if maxRequested >= PollerMaxFds() && PollerMaxFds() != -1 {
		// -1 because we need room for the reaper mailbox.
		maxRequested = PollerMaxFds() - 1
	}

	return maxRequested
}

// Endpoint is the information associated with inproc endpoint. Note that
// endpoint options are registered as well so that the peer can access them
// without a need for synchronisation, handshaking or similar.
type Endpoint struct {
	socket  *SocketBase
	options Options
}

// ThreadCtx holds the context options that apply to the threads the context
// starts.
type ThreadCtx struct {
	//  Synchronisation of access to context options.
	optSync base.Mutex

	//  Thread parameters.
	threadPriority     int
	threadSchedPolicy  int
	threadAffinityCpus map[int]struct{}
	threadNamePrefix   string
}

func (tc *ThreadCtx) CtorThreadCtx() {
	tc.threadPriority = base.ZMQ_THREAD_PRIORITY_DFLT
	tc.threadSchedPolicy = base.ZMQ_THREAD_SCHED_POLICY_DFLT
	tc.threadAffinityCpus = make(map[int]struct{})
}

// StartThread starts a new thread with proper scheduling parameters.
func (tc *ThreadCtx) StartThread(thread *base.Thread, tfn base.ThreadFn, arg any, name string) {
	thread.SetSchedulingParameters(tc.threadPriority, tc.threadSchedPolicy,
		tc.threadAffinityCpus)

	namebuf := ""
	if tc.threadNamePrefix != "" {
		namebuf = tc.threadNamePrefix + "/"
	}
	namebuf += "ZMQbg"
	if name != "" {
		namebuf += "/" + name
	}
	if len(namebuf) > 15 {
		namebuf = namebuf[:15]
	}
	thread.Start(tfn, arg, namebuf)
}

func (tc *ThreadCtx) Set(option int, optval []byte) error {
	optvallen := len(optval)
	isInt := optvallen == 4
	value := 0
	if isInt {
		value = int(int32(binary.NativeEndian.Uint32(optval)))
	}

	switch option {
	case base.ZMQ_THREAD_SCHED_POLICY:
		if isInt && value >= 0 {
			tc.optSync.Lock()
			defer tc.optSync.Unlock()
			tc.threadSchedPolicy = value
			return nil
		}

	case base.ZMQ_THREAD_AFFINITY_CPU_ADD:
		if isInt && value >= 0 {
			tc.optSync.Lock()
			defer tc.optSync.Unlock()
			tc.threadAffinityCpus[value] = struct{}{}
			return nil
		}

	case base.ZMQ_THREAD_AFFINITY_CPU_REMOVE:
		if isInt && value >= 0 {
			tc.optSync.Lock()
			defer tc.optSync.Unlock()
			if _, ok := tc.threadAffinityCpus[value]; !ok {
				return base.EINVAL
			}
			delete(tc.threadAffinityCpus, value)
			return nil
		}

	case base.ZMQ_THREAD_PRIORITY:
		if isInt && value >= 0 {
			tc.optSync.Lock()
			defer tc.optSync.Unlock()
			tc.threadPriority = value
			return nil
		}

	case base.ZMQ_THREAD_NAME_PREFIX:
		// StartThread allows max 16 chars for thread name
		if isInt {
			s := fmt.Sprint(value)
			tc.optSync.Lock()
			defer tc.optSync.Unlock()
			tc.threadNamePrefix = s
			return nil
		} else if optvallen > 0 && optvallen <= 16 {
			tc.optSync.Lock()
			defer tc.optSync.Unlock()
			tc.threadNamePrefix = string(optval)
			return nil
		}
	}

	return base.EINVAL
}

func (tc *ThreadCtx) Get(option int, optval []byte, optvallen *int) error {
	isInt := *optvallen == 4

	switch option {
	case base.ZMQ_THREAD_SCHED_POLICY:
		if isInt {
			tc.optSync.Lock()
			defer tc.optSync.Unlock()
			binary.NativeEndian.PutUint32(optval, uint32(int32(tc.threadSchedPolicy)))
			return nil
		}

	case base.ZMQ_THREAD_NAME_PREFIX:
		if isInt {
			tc.optSync.Lock()
			defer tc.optSync.Unlock()
			value, _ := strconv.Atoi(tc.threadNamePrefix)
			binary.NativeEndian.PutUint32(optval, uint32(int32(value)))
			return nil
		} else if *optvallen >= len(tc.threadNamePrefix) {
			tc.optSync.Lock()
			defer tc.optSync.Unlock()
			copy(optval, tc.threadNamePrefix)
			return nil
		}
	}

	return base.EINVAL
}

// Thread IDs of the two fixed slots.
const (
	CtxTermTid   = 0
	CtxReaperTid = 1
)

// CtxPendingConnection is an inproc connection waiting for its endpoint to be
// bound.
type CtxPendingConnection struct {
	endpoint    Endpoint
	connectPipe *Pipe
	bindPipe    *Pipe
}

// ctxSide tells which side of an inproc connection is being set up.
type ctxSide int

const (
	ctxConnectSide ctxSide = iota
	ctxBindSide
)

// Ctx is the context object. It encapsulates all the global state associated
// with the library.
type Ctx struct {
	ThreadCtx

	//  Used to check whether the object is a context.
	tag uint32

	//  Sockets belonging to this context. We need the list so that
	//  we can notify the sockets when zmq_ctx_term() is called.
	//  The sockets will return ETERM then.
	sockets base.Array[SocketBase]

	//  List of unused thread slots.
	emptySlots []uint32

	//  If true, zmq_init has been called but no socket has been created
	//  yet. Launching of I/O threads is delayed.
	starting bool

	//  If true, zmq_ctx_term was already called.
	terminating bool

	//  Synchronisation of accesses to global slot-related data: sockets,
	//  emptySlots, terminating. It also synchronises access to zombie sockets
	//  as such (as opposed to slots) and provides a memory barrier to ensure
	//  that all CPU cores see the same data.
	slotSync base.Mutex

	//  The reaper thread.
	reaper *Reaper

	//  I/O threads.
	ioThreads []*IoThread

	//  Array of pointers to mailboxes for both application and I/O threads.
	slots []IMailbox

	//  Mailbox for zmq_ctx_term thread.
	termMailbox Mailbox

	//  List of inproc endpoints within this context.
	endpoints map[string]*Endpoint

	// List of inproc connection endpoints pending a bind
	pendingConnections map[string][]CtxPendingConnection

	//  Synchronisation of access to the list of inproc endpoints.
	endpointsSync base.Mutex

	//  Maximum number of sockets that can be opened at the same time.
	maxSockets int

	//  Maximum allowed message size
	maxMsgsz int

	//  Number of I/O threads to launch.
	ioThreadCount int

	//  Does context wait (possibly forever) on termination?
	blocky bool

	//  Is IPv6 enabled on this context?
	ipv6 bool

	// Should we use zero copy message decoding in this context?
	zeroCopy bool
}

// Maximum socket ID.
var ctxMaxSocketId base.AtomicCounter

// NewCtx creates the context object.
func NewCtx() *Ctx {
	c := &Ctx{}
	c.CtorCtx()
	return c
}

func (c *Ctx) CtorCtx() {
	c.ThreadCtx.CtorThreadCtx()
	c.tag = zmqCtxTagValueGood
	c.sockets.CtorArray(func(s *SocketBase) *base.ArrayItem { return &s.ArrayItem })
	c.starting = true
	c.terminating = false
	c.reaper = nil
	c.termMailbox.CtorMailbox()
	c.endpoints = make(map[string]*Endpoint)
	c.pendingConnections = make(map[string][]CtxPendingConnection)
	c.maxSockets = clippedMaxsocket(base.ZMQ_MAX_SOCKETS_DFLT)
	c.maxMsgsz = math.MaxInt32
	c.ioThreadCount = base.ZMQ_IO_THREADS_DFLT
	c.blocky = true
	c.ipv6 = false
	c.zeroCopy = true

	//  Initialise crypto library, if needed.
	base.RandomOpen()
}

// CheckTag returns false if object is not a context.
func (c *Ctx) CheckTag() bool {
	return c.tag == zmqCtxTagValueGood
}

func (c *Ctx) Delete() {
	//  Check that there are no remaining sockets.
	base.ZmqAssert(c.sockets.Empty())

	//  Ask I/O threads to terminate. If stop signal wasn't sent to I/O
	//  thread subsequent invocation of destructor would hang-up.
	for i := range c.ioThreads {
		c.ioThreads[i].Stop()
	}

	//  Wait till I/O threads actually terminate.
	for i := range c.ioThreads {
		c.ioThreads[i].Delete()
		c.ioThreads[i] = nil
	}

	//  Deallocate the reaper thread object.
	if c.reaper != nil {
		c.reaper.Delete()
		c.reaper = nil
	}

	//  The mailboxes in slots themselves were deallocated with their
	//  corresponding IoThread/SocketBase objects.

	//  De-initialise crypto library, if needed.
	base.RandomClose()

	//  Remove the tag, so that the object is considered dead.
	c.tag = zmqCtxTagValueBad

	c.termMailbox.Delete()
}

func (c *Ctx) Valid() bool {
	return c.termMailbox.Valid()
}

// Terminate: this function is called when user invokes zmq_ctx_term. If
// there are no more sockets open it'll cause all the infrastructure to be
// shut down. If there are open sockets still, the deallocation happens after
// the last one is closed.
func (c *Ctx) Terminate() error {
	c.slotSync.Lock()

	saveTerminating := c.terminating
	c.terminating = false

	// Connect up any pending inproc connections, otherwise we will hang
	pendingCopy := make([]string, 0)
	for addr, pending := range c.pendingConnections {
		for range pending {
			pendingCopy = append(pendingCopy, addr)
		}
	}
	for _, addr := range pendingCopy {
		//  slotSync is already held: see CreateSocketLocked.
		s, _ := c.CreateSocketLocked(base.ZMQ_PAIR)
		// CreateSocketLocked might fail eg: out of memory/sockets limit reached
		base.ZmqAssert(s != nil)
		s.Bind(addr)
		s.Close()
	}
	c.terminating = saveTerminating

	if !c.starting {
		//  Check whether termination was already underway, but interrupted and now
		//  restarted.
		restarted := c.terminating
		c.terminating = true

		//  First attempt to terminate the context.
		if !restarted {
			//  First send stop command to sockets so that any blocking calls
			//  can be interrupted. If there are no sockets we can ask reaper
			//  thread to stop.
			for i, size := 0, c.sockets.Size(); i != size; i++ {
				c.sockets.At(i).Stop()
			}
			if c.sockets.Empty() {
				c.reaper.Stop()
			}
		}
		c.slotSync.Unlock()

		//  Wait till reaper thread closes all the sockets.
		var cmd Command
		err := c.termMailbox.Recv(&cmd, -1)
		if err == base.EINTR {
			return err
		}
		base.NoError(err)
		base.ZmqAssert(cmd.type_ == CommandDone)
		c.slotSync.Lock()
		base.ZmqAssert(c.sockets.Empty())
	}
	c.slotSync.Unlock()

	//  Deallocate the resources.
	c.Delete()

	return nil
}

// Shutdown: this function starts the terminate process by unblocking any
// blocking operations currently in progress and stopping any more socket
// activity (except zmq_close). This function is non-blocking. terminate must
// still be called afterwards. This function is optional, terminate will
// unblock any current operations as well.
func (c *Ctx) Shutdown() error {
	c.slotSync.Lock()
	defer c.slotSync.Unlock()

	if !c.terminating {
		c.terminating = true

		if !c.starting {
			//  Send stop command to sockets so that any blocking calls
			//  can be interrupted. If there are no sockets we can ask reaper
			//  thread to stop.
			for i, size := 0, c.sockets.Size(); i != size; i++ {
				c.sockets.At(i).Stop()
			}
			if c.sockets.Empty() {
				c.reaper.Stop()
			}
		}
	}

	return nil
}

// Set and get context properties.
func (c *Ctx) Set(option int, optval []byte) error {
	isInt := len(optval) == 4
	value := 0
	if isInt {
		value = int(int32(binary.NativeEndian.Uint32(optval)))
	}

	switch option {
	case base.ZMQ_MAX_SOCKETS:
		if isInt && value >= 1 && value == clippedMaxsocket(value) {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			c.maxSockets = value
			return nil
		}

	case base.ZMQ_IO_THREADS:
		if isInt && value >= 0 {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			c.ioThreadCount = value
			return nil
		}

	case base.ZMQ_IPV6:
		if isInt && value >= 0 {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			c.ipv6 = (value != 0)
			return nil
		}

	case base.ZMQ_BLOCKY:
		if isInt && value >= 0 {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			c.blocky = (value != 0)
			return nil
		}

	case base.ZMQ_MAX_MSGSZ:
		if isInt && value >= 0 {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			if value < math.MaxInt32 {
				c.maxMsgsz = value
			} else {
				c.maxMsgsz = math.MaxInt32
			}
			return nil
		}

	case base.ZMQ_ZERO_COPY_RECV:
		if isInt && value >= 0 {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			c.zeroCopy = (value != 0)
			return nil
		}

	default:
		return c.ThreadCtx.Set(option, optval)
	}

	return base.EINVAL
}

func (c *Ctx) Get(option int, optval []byte, optvallen *int) error {
	isInt := *optvallen == 4
	setValue := func(value int) {
		binary.NativeEndian.PutUint32(optval, uint32(int32(value)))
	}
	boolValue := func(value bool) int {
		if value {
			return 1
		}
		return 0
	}

	switch option {
	case base.ZMQ_MAX_SOCKETS:
		if isInt {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			setValue(c.maxSockets)
			return nil
		}

	case base.ZMQ_SOCKET_LIMIT:
		if isInt {
			setValue(clippedMaxsocket(65535))
			return nil
		}

	case base.ZMQ_IO_THREADS:
		if isInt {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			setValue(c.ioThreadCount)
			return nil
		}

	case base.ZMQ_IPV6:
		if isInt {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			setValue(boolValue(c.ipv6))
			return nil
		}

	case base.ZMQ_BLOCKY:
		if isInt {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			setValue(boolValue(c.blocky))
			return nil
		}

	case base.ZMQ_MAX_MSGSZ:
		if isInt {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			setValue(c.maxMsgsz)
			return nil
		}

	case base.ZMQ_MSG_T_SIZE:
		if isInt {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			setValue(MsgMsgTSize)
			return nil
		}

	case base.ZMQ_ZERO_COPY_RECV:
		if isInt {
			c.optSync.Lock()
			defer c.optSync.Unlock()
			setValue(boolValue(c.zeroCopy))
			return nil
		}

	default:
		return c.ThreadCtx.Get(option, optval, optvallen)
	}

	return base.EINVAL
}

// Int returns the value of an integer context option.
func (c *Ctx) Int(option int) (int, error) {
	var optval [4]byte
	optvallen := len(optval)

	if err := c.Get(option, optval[:], &optvallen); err == nil {
		return int(int32(binary.NativeEndian.Uint32(optval[:]))), nil
	}

	return -1, base.EINVAL
}

func (c *Ctx) Start() error {
	//  Initialise the array of mailboxes. Additional two slots are for
	//  zmq_ctx_term thread and reaper thread.
	c.optSync.Lock()
	const termAndReaperThreadsCount = 2
	mazmq := c.maxSockets
	ios := c.ioThreadCount
	c.optSync.Unlock()
	slotCount := mazmq + ios + termAndReaperThreadsCount
	c.slots = make([]IMailbox, termAndReaperThreadsCount, slotCount)
	c.emptySlots = make([]uint32, 0, slotCount-termAndReaperThreadsCount)

	//  Initialise the infrastructure for zmq_ctx_term thread.
	c.slots[CtxTermTid] = &c.termMailbox

	//  Create the reaper thread.
	c.reaper = NewReaper(c, CtxReaperTid)
	if !c.reaper.Mailbox().Valid() {
		goto failCleanupReaper
	}
	c.slots[CtxReaperTid] = c.reaper.Mailbox()
	c.reaper.Start()

	//  Create I/O thread objects and launch them.
	c.slots = c.slots[:slotCount]

	for i := termAndReaperThreadsCount; i != ios+termAndReaperThreadsCount; i++ {
		ioThread := NewIoThread(c, uint32(i))
		if !ioThread.Mailbox().Valid() {
			ioThread.Delete()
			goto failCleanupReaper
		}
		c.ioThreads = append(c.ioThreads, ioThread)
		c.slots[i] = ioThread.Mailbox()
		ioThread.Start()
	}

	//  In the unused part of the slot array, create a list of empty slots.
	for i := int32(len(c.slots)) - 1; i >= int32(ios)+termAndReaperThreadsCount; i-- {
		c.emptySlots = append(c.emptySlots, uint32(i))
	}

	c.starting = false
	return nil

failCleanupReaper:
	c.reaper.Stop()
	c.reaper.Delete()
	c.reaper = nil

	c.slots = nil
	return base.EMFILE
}

// CreateSocket creates a socket.
func (c *Ctx) CreateSocket(type_ int) (*SocketBase, error) {
	c.slotSync.Lock()
	defer c.slotSync.Unlock()

	return c.CreateSocketLocked(type_)
}

// CreateSocketLocked is the body of CreateSocket, to be called with slotSync
// held. Terminate creates sockets while holding slotSync, and base.Mutex is
// not recursive.
func (c *Ctx) CreateSocketLocked(type_ int) (*SocketBase, error) {
	//  Once zmq_ctx_term() or zmq_ctx_shutdown() was called, we can't create
	//  new sockets.
	if c.terminating {
		return nil, base.ETERM
	}

	if c.starting {
		if err := c.Start(); err != nil {
			return nil, err
		}
	}

	//  If maxSockets limit was reached, return error.
	if len(c.emptySlots) == 0 {
		return nil, base.EMFILE
	}

	//  Choose a slot for the socket.
	slot := c.emptySlots[len(c.emptySlots)-1]
	c.emptySlots = c.emptySlots[:len(c.emptySlots)-1]

	//  Generate new unique socket ID.
	sid := int(ctxMaxSocketId.Add(1)) + 1

	//  Create the socket and register its mailbox.
	s, err := SocketBaseCreate(type_, c, slot, sid)
	if s == nil {
		c.emptySlots = append(c.emptySlots, slot)
		return nil, err
	}
	c.sockets.PushBack(s)
	c.slots[slot] = s.Mailbox()

	return s, nil
}

// DestroySocket destroys a socket.
func (c *Ctx) DestroySocket(socket *SocketBase) {
	c.slotSync.Lock()
	defer c.slotSync.Unlock()

	//  Free the associated thread slot.
	tid := socket.Tid()
	c.emptySlots = append(c.emptySlots, tid)
	c.slots[tid] = nil

	//  Remove the socket from the list of sockets.
	c.sockets.Erase(socket)

	//  If zmq_ctx_term() was already called and there are no more socket
	//  we can ask reaper thread to terminate.
	if c.terminating && c.sockets.Empty() {
		c.reaper.Stop()
	}
}

// Reaper returns reference to the reaper thread object.
func (c *Ctx) Reaper() *Object {
	return &c.reaper.Object
}

// SendCommand sends command to the destination thread.
func (c *Ctx) SendCommand(tid uint32, command *Command) {
	mailboxSend(c.slots[tid], command)
}

// ChooseIoThread returns the I/O thread that is the least busy at the moment.
// Affinity specifies which I/O threads are eligible (0 = all). Returns nil if
// no I/O thread is available.
func (c *Ctx) ChooseIoThread(affinity uint64) *IoThread {
	if len(c.ioThreads) == 0 {
		return nil
	}

	//  Find the I/O thread with minimum load.
	minLoad := -1
	var selectedIoThread *IoThread
	for i := range c.ioThreads {
		if affinity == 0 || (affinity&(uint64(1)<<uint(i))) != 0 {
			load := c.ioThreads[i].Load()
			if selectedIoThread == nil || load < minLoad {
				minLoad = load
				selectedIoThread = c.ioThreads[i]
			}
		}
	}
	return selectedIoThread
}

//  Management of inproc endpoints.

func (c *Ctx) RegisterEndpoint(addr string, endpoint *Endpoint) error {
	c.endpointsSync.Lock()
	defer c.endpointsSync.Unlock()

	if _, ok := c.endpoints[addr]; ok {
		return base.EADDRINUSE
	}
	copied := &Endpoint{socket: endpoint.socket, options: endpoint.options.Copy()}
	c.endpoints[addr] = copied
	return nil
}

func (c *Ctx) UnregisterEndpoint(addr string, socket *SocketBase) error {
	c.endpointsSync.Lock()
	defer c.endpointsSync.Unlock()

	it, ok := c.endpoints[addr]
	if !ok || it.socket != socket {
		return base.ENOENT
	}

	//  Remove endpoint.
	delete(c.endpoints, addr)

	return nil
}

func (c *Ctx) UnregisterEndpoints(socket *SocketBase) {
	c.endpointsSync.Lock()
	defer c.endpointsSync.Unlock()

	for addr, it := range c.endpoints {
		if it.socket == socket {
			delete(c.endpoints, addr)
		}
	}
}

func (c *Ctx) FindEndpoint(addr string) (Endpoint, error) {
	c.endpointsSync.Lock()
	defer c.endpointsSync.Unlock()

	it, ok := c.endpoints[addr]
	if !ok {
		var empty Endpoint
		empty.options.CtorOptions()
		return empty, base.ECONNREFUSED
	}
	endpoint := Endpoint{socket: it.socket, options: it.options.Copy()}

	//  Increment the command sequence number of the peer so that it won't get
	//  deallocated until "bind" command is issued by the caller. The
	//  subsequent 'bind' has to be called with incSeqnum parameter set to
	//  false, so that the seqnum isn't incremented twice.
	endpoint.socket.IncSeqnum()

	return endpoint, nil
}

func (c *Ctx) PendConnection(addr string, endpoint *Endpoint, pipes *[2]*Pipe) {
	c.endpointsSync.Lock()
	defer c.endpointsSync.Unlock()

	pendingConnection := CtxPendingConnection{
		Endpoint{socket: endpoint.socket, options: endpoint.options.Copy()},
		pipes[0], pipes[1]}

	it, ok := c.endpoints[addr]
	if !ok {
		//  Still no bind.
		endpoint.socket.IncSeqnum()
		c.pendingConnections[addr] = append(c.pendingConnections[addr], pendingConnection)
	} else {
		//  Bind has happened in the mean time, connect directly
		ctxConnectInprocSockets(it.socket, &it.options, &pendingConnection, ctxConnectSide)
	}
}

func (c *Ctx) ConnectPending(addr string, bindSocket *SocketBase) {
	c.endpointsSync.Lock()
	defer c.endpointsSync.Unlock()

	pending := c.pendingConnections[addr]
	for p := range pending {
		ctxConnectInprocSockets(bindSocket, &c.endpoints[addr].options, &pending[p], ctxBindSide)
	}

	delete(c.pendingConnections, addr)
}

func ctxConnectInprocSockets(bindSocket *SocketBase, bindOptions *Options, pendingConnection *CtxPendingConnection, side ctxSide) {
	bindSocket.IncSeqnum()
	pendingConnection.bindPipe.SetTid(bindSocket.Tid())

	if !bindOptions.RecvRoutingId {
		var msg Msg
		ok := pendingConnection.bindPipe.Read(&msg)
		base.ZmqAssert(ok)
		err := msg.Close()
		base.NoError(err)
	}

	if !GetEffectiveConflateOption(&pendingConnection.endpoint.options) {
		pendingConnection.connectPipe.SetHwmsBoost(bindOptions.sndhwm,
			bindOptions.rcvhwm)
		pendingConnection.bindPipe.SetHwmsBoost(
			pendingConnection.endpoint.options.sndhwm,
			pendingConnection.endpoint.options.rcvhwm)

		pendingConnection.connectPipe.SetHwms(
			pendingConnection.endpoint.options.rcvhwm,
			pendingConnection.endpoint.options.sndhwm)
		pendingConnection.bindPipe.SetHwms(bindOptions.rcvhwm,
			bindOptions.sndhwm)
	} else {
		pendingConnection.connectPipe.SetHwms(-1, -1)
		pendingConnection.bindPipe.SetHwms(-1, -1)
	}

	if bindOptions.CanRecvDisconnectMsg && len(bindOptions.disconnectMsg) != 0 {
		pendingConnection.connectPipe.SetDisconnectMsg(bindOptions.disconnectMsg)
	}

	if side == ctxBindSide {
		var cmd Command
		cmd.type_ = CommandBind
		cmd.args.bind.pipe = pendingConnection.bindPipe
		bindSocket.ProcessCommand(&cmd)
		bindSocket.SendInprocConnected(pendingConnection.endpoint.socket)
	} else {
		pendingConnection.connectPipe.SendBind(&bindSocket.Own, pendingConnection.bindPipe, false)
	}

	// When a ctx is terminated all pending inproc connection will be
	// connected, but the socket will already be closed and the pipe will be in
	// PipeWaitingForDelimiter state, which means no more writes can be done
	// and the routing id write fails and causes an assert. Check if the socket
	// is open before sending.
	if pendingConnection.endpoint.options.RecvRoutingId && pendingConnection.endpoint.socket.CheckTag() {
		SendRoutingId(pendingConnection.bindPipe, bindOptions)
	}

	//  If set, send the hello msg of the bind socket to the pending connection.
	if bindOptions.CanSendHelloMsg && len(bindOptions.helloMsg) > 0 {
		SendHelloMsg(pendingConnection.bindPipe, bindOptions)
	}
}
