// "Tell them I was a writer.
//  A maker of software.
//  A humanist. A father.
//  And many things.
//  But above all, a writer.
//  Thank You. :)"
//  - Pieter Hintjens

package zmq

import (
	"encoding/binary"
	"math"
	"time"
	"unsafe"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/poll"
	"github.com/samlee-dev/gozeromq/internal/proxy"
	_ "github.com/samlee-dev/gozeromq/internal/socket/channel"
	_ "github.com/samlee-dev/gozeromq/internal/socket/client"
	_ "github.com/samlee-dev/gozeromq/internal/socket/dealer"
	_ "github.com/samlee-dev/gozeromq/internal/socket/dgram"
	_ "github.com/samlee-dev/gozeromq/internal/socket/dish"
	_ "github.com/samlee-dev/gozeromq/internal/socket/gather"
	_ "github.com/samlee-dev/gozeromq/internal/socket/pair"
	"github.com/samlee-dev/gozeromq/internal/socket/peer"
	_ "github.com/samlee-dev/gozeromq/internal/socket/pub"
	_ "github.com/samlee-dev/gozeromq/internal/socket/pull"
	_ "github.com/samlee-dev/gozeromq/internal/socket/push"
	_ "github.com/samlee-dev/gozeromq/internal/socket/radio"
	_ "github.com/samlee-dev/gozeromq/internal/socket/rep"
	_ "github.com/samlee-dev/gozeromq/internal/socket/req"
	_ "github.com/samlee-dev/gozeromq/internal/socket/router"
	_ "github.com/samlee-dev/gozeromq/internal/socket/scatter"
	_ "github.com/samlee-dev/gozeromq/internal/socket/server"
	_ "github.com/samlee-dev/gozeromq/internal/socket/stream"
	_ "github.com/samlee-dev/gozeromq/internal/socket/sub"
	_ "github.com/samlee-dev/gozeromq/internal/socket/xpub"
	_ "github.com/samlee-dev/gozeromq/internal/socket/xsub"
	"github.com/samlee-dev/gozeromq/internal/sys"
	zmqtimers "github.com/samlee-dev/gozeromq/internal/timers"
	_ "github.com/samlee-dev/gozeromq/internal/transport/ipc"
	_ "github.com/samlee-dev/gozeromq/internal/transport/socks"
	_ "github.com/samlee-dev/gozeromq/internal/transport/tcp"
	_ "github.com/samlee-dev/gozeromq/internal/transport/udp"
	_ "github.com/samlee-dev/gozeromq/internal/transport/ws"
)

// In this file a nil *Ctx, *SocketBase or *SocketPoller argument stands for
// an invalid (NULL) C pointer, and a zmq_msg_t is a Msg.
//
// A C function that sets errno returns a Go error instead: an int result
// that is only a status (0 or -1) is dropped, a meaningful one (a size, a
// count) is returned along with the error, and is -1 when the error is not
// nil, as in C.

func ZmqVersion() (major int, minor int, patch int) {
	major = base.ZMQ_VERSION_MAJOR
	minor = base.ZMQ_VERSION_MINOR
	patch = base.ZMQ_VERSION_PATCH
	return major, minor, patch
}

func ZmqStrerror(errnum int) string {
	return base.ErrnoToString(errnum)
}

//  zmq_errno has no equivalent: errno is not a thread-local variable here,
//  each function returns its error explicitly (see doc.go).

//  New context API

func ZmqCtxNew() (*core.Ctx, error) {
	//  We do this before the ctx constructor since its embedded mailbox
	//  object needs the network to be up and running (at least on Windows).
	if !core.InitializeNetwork() {
		//  InitializeNetwork can only fail in its OpenPGM initialisation,
		//  with EINVAL.
		return nil, base.EINVAL
	}

	//  Create 0MQ context.
	ctx := core.NewCtx()
	if ctx != nil {
		if !ctx.Valid() {
			ctx.Delete()
			//  errno is the one left by the failed creation of the
			//  signaler's file descriptor.
			return nil, base.EMFILE
		}
	}
	return ctx, nil
}

func ZmqCtxTerm(ctx *core.Ctx) error {
	if ctx == nil || !ctx.CheckTag() {
		return base.EFAULT
	}

	err := ctx.Terminate()

	//  Shut down only if termination was not interrupted by a signal.
	if err != base.EINTR {
		core.ShutdownNetwork()
	}

	return err
}

func ZmqCtxShutdown(ctx *core.Ctx) error {
	if ctx == nil || !ctx.CheckTag() {
		return base.EFAULT
	}
	return ctx.Shutdown()
}

func ZmqCtxSet(ctx *core.Ctx, option int, optval int) error {
	var optvalBuf [4]byte
	binary.NativeEndian.PutUint32(optvalBuf[:], uint32(int32(optval)))
	return ZmqCtxSetExt(ctx, option, optvalBuf[:])
}

func ZmqCtxSetExt(ctx *core.Ctx, option int, optval []byte) error {
	if ctx == nil || !ctx.CheckTag() {
		return base.EFAULT
	}
	return ctx.Set(option, optval)
}

// ZmqCtxGet returns -1 along with the error.
func ZmqCtxGet(ctx *core.Ctx, option int) (int, error) {
	if ctx == nil || !ctx.CheckTag() {
		return -1, base.EFAULT
	}
	return ctx.Int(option)
}

func ZmqCtxGetExt(ctx *core.Ctx, option int, optval []byte, optvallen *int) error {
	if ctx == nil || !ctx.CheckTag() {
		return base.EFAULT
	}
	return ctx.Get(option, optval, optvallen)
}

//  Stable/legacy context API

// ZmqInit may return a context along with an error: the one of zmq_ctx_set.
func ZmqInit(ioThreads int) (*core.Ctx, error) {
	if ioThreads >= 0 {
		ctx, err := ZmqCtxNew()
		//  The result of ZmqCtxSet is not checked, but its error is the
		//  one the caller sees.
		if errSet := ZmqCtxSet(ctx, base.ZMQ_IO_THREADS, ioThreads); errSet != nil {
			err = errSet
		}
		return ctx, err
	}
	return nil, base.EINVAL
}

func ZmqTerm(ctx *core.Ctx) error {
	return ZmqCtxTerm(ctx)
}

func ZmqCtxDestroy(ctx *core.Ctx) error {
	return ZmqCtxTerm(ctx)
}

// Sockets

func asSocketBaseT(s *core.SocketBase) (*core.SocketBase, error) {
	if s == nil || !s.CheckTag() {
		return nil, base.ENOTSOCK
	}
	return s, nil
}

func ZmqSocket(ctx *core.Ctx, type_ int) (*core.SocketBase, error) {
	if ctx == nil || !ctx.CheckTag() {
		return nil, base.EFAULT
	}
	return ctx.CreateSocket(type_)
}

func ZmqClose(s *core.SocketBase) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	s.Close()
	return nil
}

func ZmqSetsockopt(s *core.SocketBase, option int, optval []byte) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	return s.Setsockopt(option, optval)
}

func ZmqGetsockopt(s *core.SocketBase, option int, optval []byte, optvallen *int) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	return s.Getsockopt(option, optval, optvallen)
}

// ZmqSocketMonitorVersioned: a nil addr stops the monitor.
func ZmqSocketMonitorVersioned(s *core.SocketBase, addr *string, events uint64, eventVersion int, type_ int) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	return s.Monitor(addr, events, eventVersion, type_)
}

func ZmqSocketMonitor(s *core.SocketBase, addr *string, events int) error {
	return ZmqSocketMonitorVersioned(s, addr, uint64(events), 1, base.ZMQ_PAIR)
}

func ZmqJoin(s *core.SocketBase, group string) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	return s.Join(group)
}

func ZmqLeave(s *core.SocketBase, group string) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	return s.Leave(group)
}

func ZmqBind(s *core.SocketBase, addr string) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	return s.Bind(addr)
}

func ZmqConnect(s *core.SocketBase, addr string) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	return s.Connect(addr)
}

// ZmqConnectPeer returns the routing id 0 along with the error.
func ZmqConnectPeer(s *core.SocketBase, addr string) (uint32, error) {
	//  The type assertion to *peer.Peer is done below, once the socket is
	//  known to be one.
	if s == nil || !s.CheckTag() {
		return 0, base.ENOTSOCK
	}

	var socketType [4]byte
	socketTypeSize := len(socketType)
	if err := s.Getsockopt(base.ZMQ_TYPE, socketType[:], &socketTypeSize); err != nil {
		return 0, err
	}

	if int(int32(binary.NativeEndian.Uint32(socketType[:]))) != base.ZMQ_PEER {
		return 0, base.ENOTSUP
	}

	return s.VSocketBase.(*peer.Peer).ConnectPeer(addr)
}

func ZmqUnbind(s *core.SocketBase, addr string) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	return s.TermEndpoint(addr)
}

func ZmqDisconnect(s *core.SocketBase, addr string) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	return s.TermEndpoint(addr)
}

// Sending functions.
//
// They return the number of bytes or parts sent, -1 along with the error.

func sSendmsg(s *core.SocketBase, msg *core.Msg, flags int) (int, error) {
	sz := ZmqMsgSize(msg)
	if err := s.Send(msg, flags); err != nil {
		return -1, err
	}

	//  Ideally this would be the ZMQ_MAX_MSGSZ option of the context.
	maxMsgsz := math.MaxInt32

	//  Truncate returned size to INT_MAX to avoid overflow to negative values
	if sz < maxMsgsz {
		return sz, nil
	}
	return maxMsgsz, nil
}

/*  To be deprecated once zmq_msg_send() is stable                           */
func ZmqSendmsg(s *core.SocketBase, msg *core.Msg, flags int) (int, error) {
	return ZmqMsgSend(msg, s, flags)
}

func ZmqSend(s *core.SocketBase, buf []byte, flags int) (int, error) {
	s, err := asSocketBaseT(s)
	if s == nil {
		return -1, err
	}
	msg := core.GetMsg()
	defer core.PutMsg(msg)
	if err := ZmqMsgInitBuffer(msg, buf); err != nil {
		return -1, err
	}

	rc, err := sSendmsg(s, msg, flags)
	if err != nil {
		base.NoError(ZmqMsgClose(msg))
		return -1, err
	}
	//  Note the optimisation here. We don't close the msg object as it is
	//  empty anyway. This may change when implementation of zmq_msg_t changes.
	return rc, nil
}

func ZmqSendConst(s *core.SocketBase, buf []byte, flags int) (int, error) {
	s, err := asSocketBaseT(s)
	if s == nil {
		return -1, err
	}
	var msg core.Msg
	if err := ZmqMsgInitData(&msg, buf, nil, nil); err != nil {
		return -1, err
	}

	rc, err := sSendmsg(s, &msg, flags)
	if err != nil {
		base.NoError(ZmqMsgClose(&msg))
		return -1, err
	}
	//  Note the optimisation here. We don't close the msg object as it is
	//  empty anyway. This may change when implementation of zmq_msg_t changes.
	return rc, nil
}

// Send multiple messages.
// TODO: this function has no man page
//
// If flag bit ZMQ_SNDMORE is set the vector is treated as
// a single multi-part message, i.e. the last message has
// ZMQ_SNDMORE bit switched off.
//
// ZmqSendiov: each iovec is an element of a, a []byte.
func ZmqSendiov(s *core.SocketBase, a [][]byte, flags int) (int, error) {
	s, err := asSocketBaseT(s)
	if s == nil {
		return -1, err
	}
	count := len(a)
	if count <= 0 || a == nil {
		return -1, base.EINVAL
	}

	rc := 0
	var msg core.Msg

	for i := 0; i < count; i++ {
		err = ZmqMsgInitSize(&msg, len(a[i]))
		if err != nil {
			rc = -1
			break
		}
		copy(ZmqMsgData(&msg), a[i])
		if i == count-1 {
			flags = flags &^ base.ZMQ_SNDMORE
		}
		rc, err = sSendmsg(s, &msg, flags)
		if err != nil {
			base.NoError(ZmqMsgClose(&msg))
			rc = -1
			break
		}
	}
	return rc, err
}

// Receiving functions.
//
// They return the number of bytes or parts received, -1 along with the
// error.

func sRecvmsg(s *core.SocketBase, msg *core.Msg, flags int) (int, error) {
	if err := s.Recv(msg, flags); err != nil {
		return -1, err
	}

	//  Truncate returned size to INT_MAX to avoid overflow to negative values
	sz := ZmqMsgSize(msg)
	if sz < math.MaxInt32 {
		return sz, nil
	}
	return math.MaxInt32, nil
}

/*  To be deprecated once zmq_msg_recv() is stable                           */
func ZmqRecvmsg(s *core.SocketBase, msg *core.Msg, flags int) (int, error) {
	return ZmqMsgRecv(msg, s, flags)
}

// ZmqRecv receives a message into buf and returns its full size.
func ZmqRecv(s *core.SocketBase, buf []byte, flags int) (int, error) {
	s, err := asSocketBaseT(s)
	if s == nil {
		return -1, err
	}
	var msg core.Msg
	rc := ZmqMsgInit(&msg)
	base.ErrnoAssert(rc == 0, nil)

	nbytes, err := sRecvmsg(s, &msg, flags)
	if err != nil {
		base.NoError(ZmqMsgClose(&msg))
		return -1, err
	}

	//  An oversized message is silently truncated.
	toCopy := len(buf)
	if nbytes < len(buf) {
		toCopy = nbytes
	}

	//  We explicitly allow a null buffer argument if len is zero
	if toCopy != 0 {
		copy(buf, ZmqMsgData(&msg)[:toCopy])
	}
	base.NoError(ZmqMsgClose(&msg))

	return nbytes, nil
}

// Receive a multi-part message
//
// Receives up to *count parts of a multi-part message.
// Sets *count to the actual number of parts read.
// ZMQ_RCVMORE is set to indicate if a complete multi-part message was read.
// Returns number of message parts read, or -1 with an error.
//
// Note: even if -1 is returned, some parts of the message
// may have been read. Therefore the client must consult
// *count to retrieve message parts successfully read,
// even if -1 is returned.
// TODO: this function has no man page
//
// ZmqRecviov: the parts are stored in *a, that holds *count elements at
// least. Each part read is a newly allocated []byte.
func ZmqRecviov(s *core.SocketBase, a *[][]byte, count *int, flags int) (int, error) {
	s, err := asSocketBaseT(s)
	if s == nil {
		return -1, err
	}
	if count == nil || *count <= 0 || a == nil {
		return -1, base.EINVAL
	}

	countIn := *count
	nread := 0
	recvmore := true

	*count = 0

	for i := 0; recvmore && i < countIn; i++ {
		var msg core.Msg
		rc := ZmqMsgInit(&msg)
		base.ErrnoAssert(rc == 0, nil)

		_, err = sRecvmsg(s, &msg, flags)
		if err != nil {
			base.NoError(ZmqMsgClose(&msg))
			nread = -1
			break
		}

		//  The length of the slice is iov_len. (No ENOMEM, see README.)
		(*a)[i] = make([]byte, ZmqMsgSize(&msg))
		copy((*a)[i], ZmqMsgData(&msg))
		// Assume zmq_socket ZMQ_RVCMORE is properly set.
		pMsg := &msg
		recvmore = pMsg.Flags()&core.MsgMore != 0
		base.NoError(ZmqMsgClose(&msg))
		*count++
		nread++
	}
	return nread, err
}

// Message manipulators.

func ZmqMsgInit(msg *core.Msg) int {
	return msg.Init()
}

func ZmqMsgInitSize(msg *core.Msg, size int) error {
	return msg.InitSize(size)
}

func ZmqMsgInitBuffer(msg *core.Msg, buf []byte) error {
	return msg.InitBuffer(buf)
}

func ZmqMsgInitData(msg *core.Msg, data []byte, ffn core.MsgFreeFn, hint any) error {
	return msg.InitData(data, ffn, hint)
}

func ZmqMsgSend(msg *core.Msg, s *core.SocketBase, flags int) (int, error) {
	s, err := asSocketBaseT(s)
	if s == nil {
		return -1, err
	}
	return sSendmsg(s, msg, flags)
}

func ZmqMsgRecv(msg *core.Msg, s *core.SocketBase, flags int) (int, error) {
	s, err := asSocketBaseT(s)
	if s == nil {
		return -1, err
	}
	return sRecvmsg(s, msg, flags)
}

func ZmqMsgClose(msg *core.Msg) error {
	return msg.Close()
}

func ZmqMsgMove(dest *core.Msg, src *core.Msg) error {
	return dest.Move(src)
}

func ZmqMsgCopy(dest *core.Msg, src *core.Msg) error {
	return dest.Copy(src)
}

func ZmqMsgData(msg *core.Msg) []byte {
	return msg.Data()
}

func ZmqMsgSize(msg *core.Msg) int {
	return msg.Size()
}

func ZmqMsgMore(msg *core.Msg) int {
	rc, _ := ZmqMsgGet(msg, base.ZMQ_MORE)
	return rc
}

// ZmqMsgGet returns -1 along with the error.
func ZmqMsgGet(msg *core.Msg, property int) (int, error) {
	switch property {
	case base.ZMQ_MORE:
		if msg.Flags()&core.MsgMore != 0 {
			return 1, nil
		}
		return 0, nil
	case base.ZMQ_SRCFD:
		fdString, err := ZmqMsgGets(msg, "__fd")
		if err != nil {
			return -1, err
		}

		return base.Atoi(fdString), nil
	case base.ZMQ_SHARED:
		if msg.IsCmsg() || msg.Flags()&core.MsgShared != 0 {
			return 1, nil
		}
		return 0, nil
	default:
		return -1, base.EINVAL
	}
}

func ZmqMsgSet(msg *core.Msg, property int, optval int) error {
	//  No properties supported at present
	return base.EINVAL
}

func ZmqMsgSetRoutingId(msg *core.Msg, routingId uint32) error {
	return msg.SetRoutingId(routingId)
}

func ZmqMsgRoutingId(msg *core.Msg) uint32 {
	return msg.RoutingId()
}

func ZmqMsgSetGroup(msg *core.Msg, group string) error {
	return msg.SetGroup(group)
}

func ZmqMsgGroup(msg *core.Msg) string {
	return msg.Group()
}

//  Get message metadata string

// ZmqMsgGets returns the error EINVAL when the property is absent.
func ZmqMsgGets(msg *core.Msg, property string) (value string, err error) {
	metadata := msg.Metadata()
	found := false
	if metadata != nil {
		value, found = metadata.Get(property)
	}
	if found {
		return value, nil
	}

	return "", base.EINVAL
}

// Polling.

// ZmqPollitem is an item of ZmqPoll (zmq_pollitem_t). A nil Socket means
// that the item is the raw file descriptor Fd.
type ZmqPollitem struct {
	Socket  *core.SocketBase
	Fd      base.Fd
	Events  int16
	Revents int16
}

// ZmqPollerEvent is an event reported by ZmqPollerWait (zmq_poller_event_t).
type ZmqPollerEvent struct {
	Socket   *core.SocketBase
	Fd       base.Fd
	UserData any
	Events   int16
}

func zmqPollerPoll(items []ZmqPollitem, timeout int) (int, error) {
	nitems := len(items)

	// implement zmq_poll on top of zmq_poller
	var err error
	poller := poll.NewSocketPoller()
	defer poller.Delete()
	events := make([]ZmqPollerEvent, nitems)

	repeatItems := false
	//  Register sockets with poller
	for i := 0; i < nitems; i++ {
		items[i].Revents = 0

		modify := false
		e := items[i].Events
		if items[i].Socket != nil {
			//  Poll item is a 0MQ socket.
			for j := 0; j < i; j++ {
				// Check for repeat entries
				if items[j].Socket == items[i].Socket {
					repeatItems = true
					modify = true
					e |= items[j].Events
				}
			}
			if modify {
				err = ZmqPollerModify(poller, items[i].Socket, e)
			} else {
				err = ZmqPollerAdd(poller, items[i].Socket, nil, e)
			}
			if err != nil {
				return -1, err
			}
		} else {
			//  Poll item is a raw file descriptor.
			for j := 0; j < i; j++ {
				// Check for repeat entries
				if items[j].Socket == nil && items[j].Fd == items[i].Fd {
					repeatItems = true
					modify = true
					e |= items[j].Events
				}
			}
			if modify {
				err = ZmqPollerModifyFd(poller, items[i].Fd, e)
			} else {
				err = ZmqPollerAddFd(poller, items[i].Fd, nil, e)
			}
			if err != nil {
				return -1, err
			}
		}
	}

	//  Wait for events
	rc, err := ZmqPollerWaitAll(poller, events, timeout)
	if err != nil {
		if err == base.EAGAIN {
			return 0, nil
		}
		return -1, err
	}

	//  Transform poller events into zmq_pollitem events.
	//  items contains all items, while events only contains fired events.
	//  If no sockets are repeated (likely), the two are still co-ordered, so step through the items
	//  checking for matches only on the first event.
	//  If there are repeat items, they cannot be assumed to be co-ordered,
	//  so each pollitem must check fired events from the beginning.
	jStart := 0
	foundEvents := rc
	for i := 0; i < nitems; i++ {
		for j := jStart; j < foundEvents; j++ {
			if (items[i].Socket != nil && items[i].Socket == events[j].Socket) ||
				(!(items[i].Socket != nil || events[j].Socket != nil) &&
					items[i].Fd == events[j].Fd) {
				items[i].Revents = events[j].Events & items[i].Events
				if !repeatItems {
					// no repeats, we can ignore events we've already seen
					jStart++
				}
				break
			}
			if !repeatItems {
				// no repeats, never have to look at j > j_start
				break
			}
		}
	}

	//  Cleanup
	return rc, nil
}

// ZmqPoll polls items for events; timeout is in milliseconds, -1 to wait forever. It returns the
// number of items with events, -1 along with the error.
func ZmqPoll(items []ZmqPollitem, timeout int) (int, error) {
	nitems := len(items)

	// if poller is present, use that if there is at least 1 thread-safe socket,
	// otherwise fall back to the previous implementation as it's faster.
	for i := 0; i != nitems; i++ {
		if items[i].Socket != nil {
			s, err := asSocketBaseT(items[i].Socket)
			if s != nil {
				if s.IsThreadSafe() {
					return zmqPollerPoll(items, timeout)
				}
			} else {
				//asSocketBaseT returned nil : socket is invalid
				return -1, err
			}
		}
	}
	if nitems == 0 {
		if timeout == 0 {
			return 0, nil
		}
		//  Sleep for timeout milliseconds (usleep). Not interrupted, see
		//  pollRetryingEINTR.
		useconds := uint32(timeout * 1000)
		time.Sleep(time.Duration(useconds) * time.Microsecond)
		return 0, nil
	}

	var clock base.Clock
	clock.CtorClock()
	var now uint64 = 0
	var end uint64 = 0
	pollfds := make([]sys.PollFd, nitems)

	//  Build pollset for poll () system call.
	for i := 0; i != nitems; i++ {
		//  If the poll item is a 0MQ socket, we poll on the file descriptor
		//  retrieved by the ZMQ_FD socket option.
		if items[i].Socket != nil {
			var zmqFd [core.FdSize]byte
			zmqFdSize := len(zmqFd)
			if err := ZmqGetsockopt(items[i].Socket, base.ZMQ_FD, zmqFd[:], &zmqFdSize); err != nil {
				return -1, err
			}
			pollfds[i].Fd = sys.PollFdFd(core.GetFd(zmqFd[:]))
			if items[i].Events != 0 {
				pollfds[i].Events = sys.POLLIN
			} else {
				pollfds[i].Events = 0
			}
		} else {
			//  Else, the poll item is a raw file descriptor. Just convert the
			//  events to normal POLLIN/POLLOUT for poll ().
			pollfds[i].Fd = sys.PollFdFd(items[i].Fd)
			pollfds[i].Events = 0
			if items[i].Events&base.ZMQ_POLLIN != 0 {
				pollfds[i].Events |= sys.POLLIN
			}
			if items[i].Events&base.ZMQ_POLLOUT != 0 {
				pollfds[i].Events |= sys.POLLOUT
			}
			if items[i].Events&base.ZMQ_POLLPRI != 0 {
				pollfds[i].Events |= sys.POLLPRI
			}
		}
	}

	firstPass := true
	nevents := 0

	for {
		//  Compute the timeout for the subsequent poll.
		var pollTimeout int
		if firstPass {
			pollTimeout = 0
		} else if timeout < 0 {
			pollTimeout = -1
		} else {
			pollTimeout = int(min(end-now, math.MaxInt32))
		}

		//  Wait for events.
		{
			rc, err := base.PollRetryingEINTR(pollfds, pollTimeout)
			if rc == -1 && err == base.EINTR {
				return -1, base.EINTR
			}
			base.ErrnoAssert(rc >= 0, err)
		}
		//  Check for the events.
		for i := 0; i != nitems; i++ {
			items[i].Revents = 0

			//  The poll item is a 0MQ socket. Retrieve pending events
			//  using the ZMQ_EVENTS socket option.
			if items[i].Socket != nil {
				var zmqEventsBuf [4]byte
				zmqEventsSize := len(zmqEventsBuf)
				if err := ZmqGetsockopt(items[i].Socket, base.ZMQ_EVENTS, zmqEventsBuf[:], &zmqEventsSize); err != nil {
					return -1, err
				}
				zmqEvents := binary.NativeEndian.Uint32(zmqEventsBuf[:])
				if items[i].Events&base.ZMQ_POLLOUT != 0 && zmqEvents&base.ZMQ_POLLOUT != 0 {
					items[i].Revents |= base.ZMQ_POLLOUT
				}
				if items[i].Events&base.ZMQ_POLLIN != 0 && zmqEvents&base.ZMQ_POLLIN != 0 {
					items[i].Revents |= base.ZMQ_POLLIN
				}
			} else {
				//  Else, the poll item is a raw file descriptor, simply convert
				//  the events to zmq_pollitem_t-style format.
				if pollfds[i].Revents&sys.POLLIN != 0 {
					items[i].Revents |= base.ZMQ_POLLIN
				}
				if pollfds[i].Revents&sys.POLLOUT != 0 {
					items[i].Revents |= base.ZMQ_POLLOUT
				}
				if pollfds[i].Revents&sys.POLLPRI != 0 {
					items[i].Revents |= base.ZMQ_POLLPRI
				}
				if pollfds[i].Revents&^(sys.POLLIN|sys.POLLOUT|sys.POLLPRI) != 0 {
					items[i].Revents |= base.ZMQ_POLLERR
				}
			}

			if items[i].Revents != 0 {
				nevents++
			}
		}

		//  If timeout is zero, exit immediately whether there are events or not.
		if timeout == 0 {
			break
		}

		//  If there are events to return, we can exit immediately.
		if nevents != 0 {
			break
		}

		//  At this point we are meant to wait for events but there are none.
		//  If timeout is infinite we can just loop until we get some events.
		if timeout < 0 {
			if firstPass {
				firstPass = false
			}
			continue
		}

		//  The timeout is finite and there are no events. In the first pass
		//  we get a timestamp of when the polling have begun. (We assume that
		//  first pass have taken negligible time). We also compute the time
		//  when the polling should time out.
		if firstPass {
			now = clock.NowMs()
			end = now + uint64(timeout)
			if now == end {
				break
			}
			firstPass = false
			continue
		}

		//  Find out whether timeout have expired.
		now = clock.NowMs()
		if now >= end {
			break
		}
	}

	return nevents, nil
}

//  The poller functionality

func ZmqPollerNew() (*poll.SocketPoller, error) {
	poller := poll.NewSocketPoller()
	if poller == nil {
		return nil, base.ENOMEM
	}
	return poller, nil
}

func ZmqPollerDestroy(pollerP **poll.SocketPoller) error {
	if pollerP != nil {
		poller := *pollerP
		if poller != nil && poller.CheckTag() {
			poller.Delete()
			*pollerP = nil
			return nil
		}
	}
	return base.EFAULT
}

func checkPoller(poller *poll.SocketPoller) error {
	if poller == nil || !poller.CheckTag() {
		return base.EFAULT
	}

	return nil
}

func checkEvents(events int16) error {
	if events&^(base.ZMQ_POLLIN|base.ZMQ_POLLOUT|base.ZMQ_POLLERR|base.ZMQ_POLLPRI) != 0 {
		return base.EINVAL
	}
	return nil
}

func checkPollerRegistrationArgs(poller *poll.SocketPoller, s *core.SocketBase) error {
	if err := checkPoller(poller); err != nil {
		return err
	}

	if s == nil || !s.CheckTag() {
		return base.ENOTSOCK
	}

	return nil
}

func checkPollerFdRegistrationArgs(poller *poll.SocketPoller, fd base.Fd) error {
	if err := checkPoller(poller); err != nil {
		return err
	}

	if fd == base.RetiredFd {
		return base.EBADF
	}

	return nil
}

// ZmqPollerSize returns -1 along with the error.
func ZmqPollerSize(poller *poll.SocketPoller) (int, error) {
	if err := checkPoller(poller); err != nil {
		return -1, err
	}

	return poller.Size(), nil
}

func ZmqPollerAdd(poller *poll.SocketPoller, s *core.SocketBase, userData any, events int16) error {
	if err := checkPollerRegistrationArgs(poller, s); err != nil {
		return err
	}
	if err := checkEvents(events); err != nil {
		return err
	}

	socket := s

	return poller.Add(socket, userData, events)
}

func ZmqPollerAddFd(poller *poll.SocketPoller, fd base.Fd, userData any, events int16) error {
	if err := checkPollerFdRegistrationArgs(poller, fd); err != nil {
		return err
	}
	if err := checkEvents(events); err != nil {
		return err
	}

	return poller.AddFd(fd, userData, events)
}

func ZmqPollerModify(poller *poll.SocketPoller, s *core.SocketBase, events int16) error {
	if err := checkPollerRegistrationArgs(poller, s); err != nil {
		return err
	}
	if err := checkEvents(events); err != nil {
		return err
	}

	socket := s

	return poller.Modify(socket, events)
}

func ZmqPollerModifyFd(poller *poll.SocketPoller, fd base.Fd, events int16) error {
	if err := checkPollerFdRegistrationArgs(poller, fd); err != nil {
		return err
	}
	if err := checkEvents(events); err != nil {
		return err
	}

	return poller.ModifyFd(fd, events)
}

func ZmqPollerRemove(poller *poll.SocketPoller, s *core.SocketBase) error {
	if err := checkPollerRegistrationArgs(poller, s); err != nil {
		return err
	}

	socket := s

	return poller.Remove(socket)
}

func ZmqPollerRemoveFd(poller *poll.SocketPoller, fd base.Fd) error {
	if err := checkPollerFdRegistrationArgs(poller, fd); err != nil {
		return err
	}

	return poller.RemoveFd(fd)
}

// ZmqPollerWait waits for one event; a nil event is EFAULT.
func ZmqPollerWait(poller *poll.SocketPoller, event *ZmqPollerEvent, timeout int) error {
	//  A slice of one event.
	var events []ZmqPollerEvent
	if event != nil {
		events = unsafe.Slice(event, 1)
	}
	_, err := ZmqPollerWaitAll(poller, events, timeout)

	if err != nil && event != nil {
		event.Socket = nil
		event.Fd = base.RetiredFd
		event.UserData = nil
		event.Events = 0
	}
	// wait_all returns number of events, but we return 0 for any success
	return err
}

// ZmqPollerWaitAll waits for at most len(events) events; a nil slice is
// EFAULT. It returns the number of events, -1 along with the error.
func ZmqPollerWaitAll(poller *poll.SocketPoller, events []ZmqPollerEvent, timeout int) (int, error) {
	if err := checkPoller(poller); err != nil {
		return -1, err
	}

	if events == nil {
		return -1, base.EFAULT
	}

	//  ZmqPollerEvent and SocketPollerEvent are distinct types, so the
	//  events are copied to and from an array of SocketPollerEvent.
	pollerEvents := make([]poll.SocketPollerEvent, len(events))
	for i := range events {
		pollerEvents[i] = poll.SocketPollerEvent{Socket: events[i].Socket, Fd: events[i].Fd, UserData: events[i].UserData, Events: events[i].Events}
	}

	rc, err := poller.Wait(pollerEvents, timeout)

	for i := range events {
		events[i] = ZmqPollerEvent{Socket: pollerEvents[i].Socket, Fd: pollerEvents[i].Fd, UserData: pollerEvents[i].UserData, Events: pollerEvents[i].Events}
	}

	return rc, err
}

func ZmqPollerFd(poller *poll.SocketPoller, fd *base.Fd) error {
	if poller == nil || !poller.CheckTag() {
		return base.EFAULT
	}
	return poller.SignalerFd(fd)
}

//  Peer-specific state

// ZmqSocketGetPeerState returns -1 along with the error.
func ZmqSocketGetPeerState(s *core.SocketBase, routingId []byte) (int, error) {
	s, err := asSocketBaseT(s)
	if s == nil {
		return -1, err
	}

	return s.VSocketBase.PeerState(routingId)
}

//  Timers

func ZmqTimersNew() (*zmqtimers.Timers, error) {
	timers := zmqtimers.NewTimers()
	return timers, nil
}

// ZmqTimersDestroy: timersP itself is not checked.
func ZmqTimersDestroy(timersP **zmqtimers.Timers) error {
	timers := *timersP
	if timers == nil || !timers.CheckTag() {
		return base.EFAULT
	}
	timers.Delete()
	*timersP = nil
	return nil
}

// ZmqTimersAdd returns the timer id, -1 along with the error.
func ZmqTimersAdd(timers *zmqtimers.Timers, interval int, handler zmqtimers.TimersTimerFn, arg any) (int, error) {
	if timers == nil || !timers.CheckTag() {
		return -1, base.EFAULT
	}

	return timers.Add(interval, handler, arg)
}

func ZmqTimersCancel(timers *zmqtimers.Timers, timerId int) error {
	if timers == nil || !timers.CheckTag() {
		return base.EFAULT
	}

	return timers.Cancel(timerId)
}

func ZmqTimersSetInterval(timers *zmqtimers.Timers, timerId int, interval int) error {
	if timers == nil || !timers.CheckTag() {
		return base.EFAULT
	}

	return timers.SetInterval(timerId, interval)
}

func ZmqTimersReset(timers *zmqtimers.Timers, timerId int) error {
	if timers == nil || !timers.CheckTag() {
		return base.EFAULT
	}

	return timers.Reset(timerId)
}

// ZmqTimersTimeout returns -1 along with the error. When there is no timer
// the result is -1 and the error is nil: it is not an error.
func ZmqTimersTimeout(timers *zmqtimers.Timers) (int, error) {
	if timers == nil || !timers.CheckTag() {
		return -1, base.EFAULT
	}

	return timers.Timeout(), nil
}

func ZmqTimersExecute(timers *zmqtimers.Timers) error {
	if timers == nil || !timers.CheckTag() {
		return base.EFAULT
	}

	return timers.Execute()
}

//  The proxy functionality

func ZmqProxy(frontend *core.SocketBase, backend *core.SocketBase, capture *core.SocketBase) error {
	if frontend == nil || backend == nil {
		return base.EFAULT
	}
	// Runs ProxySteerable with a nil control socket.
	return proxy.Proxy(frontend, backend, capture)
}

func ZmqProxySteerable(frontend *core.SocketBase, backend *core.SocketBase, capture *core.SocketBase, control *core.SocketBase) error {
	if frontend == nil || backend == nil {
		return base.EFAULT
	}
	return proxy.ProxySteerable(frontend, backend, capture, control)
}

//  The deprecated device functionality

func ZmqDevice(type_ int, frontend *core.SocketBase, backend *core.SocketBase) error {
	return proxy.Proxy(frontend, backend, nil)
}

//  Probe library capabilities; for now, reports on transport and security

func ZmqHas(capability string) int {
	//  ipc, where the system has unix-domain sockets (checked at run time
	//  on Windows).
	if capability == core.ProtocolNameIpc && sys.HaveIPC() {
		return 1
	}
	//  TIPC is not implemented, so not reported.
	//  ZMQ_HAVE_CURVE
	if capability == "curve" {
		return 1
	}
	//  ZMQ_BUILD_DRAFT_API
	if capability == "draft" {
		return 1
	}
	//  ZMQ_HAVE_WS
	if capability == "WS" {
		return 1
	}
	//  ZMQ_HAVE_WSS
	if capability == "WSS" {
		return 1
	}
	//  Whatever the application asked for, we don't have
	return 0
}

func ZmqSocketMonitorPipesStats(s *core.SocketBase) error {
	s, err := asSocketBaseT(s)
	if s == nil {
		return err
	}
	return s.QueryPipesStats()
}
