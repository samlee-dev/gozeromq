package xsub

import (
	"encoding/binary"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
	"github.com/samlee-dev/gozeromq/internal/trie"
)

// Xsub is an XSUB socket.
type Xsub struct {
	core.SocketBase

	//  Fair queueing object for inbound pipes.
	fq route.Fq

	//  Object for distributing the subscriptions upstream.
	dist route.Dist

	//  The repository of subscriptions.
	// TODO(port): the trie-with-size subscription repository (only the radix
	// tree is ported)
	subscriptions trie.RadixTree

	// If true, send all unsubscription messages upstream, not just
	// unique ones
	verboseUnsubs bool

	//  If true, 'message' contains a matching message to return on the
	//  next recv call.
	hasMessage bool
	message    core.Msg

	//  If true, part of a multipart message was already sent, but
	//  there are following parts still waiting.
	moreSend bool

	//  If true, part of a multipart message was already received, but
	//  there are following parts still waiting.
	moreRecv bool

	//  If true, subscribe and cancel messages are processed for the rest
	//  of multipart message.
	processSubscribe bool

	//  This option is enabled with ZMQ_ONLY_FIRST_SUBSCRIBE.
	//  If true, messages following subscribe/unsubscribe in a multipart
	//  message are treated as user data regardless of the first byte.
	onlyFirstSubscribe bool
}

func NewXsub(parent *core.Ctx, tid uint32, sid int) *Xsub {
	x := &Xsub{}
	x.CtorXsub(parent, tid, sid)
	return x
}

func (x *Xsub) CtorXsub(parent *core.Ctx, tid uint32, sid int) {
	x.SocketBase.CtorSocketBase(parent, tid, sid, false)
	x.SetVirtualSocketBase(x)
	x.fq.CtorFq()
	x.dist.CtorDist()
	x.subscriptions.CtorRadixTree()
	x.verboseUnsubs = false
	x.hasMessage = false
	x.moreSend = false
	x.moreRecv = false
	x.processSubscribe = false
	x.onlyFirstSubscribe = false

	x.Options.Type = base.ZMQ_XSUB

	//  When socket is being closed down we don't want to wait till pending
	//  subscription commands are sent to the wire.
	x.Options.Linger.Store(0)

	rc := x.message.Init()
	base.ErrnoAssert(rc == 0, nil)
}

func (x *Xsub) Delete() {
	err := x.message.Close()
	base.NoError(err)

	x.subscriptions.Delete()
	x.dist.Delete()
	x.fq.Delete()
	x.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (x *Xsub) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)
	x.fq.Attach(pipe)
	x.dist.Attach(pipe)

	//  Send all the cached subscriptions to the new upstream peer.
	x.subscriptions.Apply(XsubSendSubscription, pipe)
	pipe.Flush()
}

func (x *Xsub) XreadActivated(pipe *core.Pipe) {
	x.fq.Activated(pipe)
}

func (x *Xsub) XwriteActivated(pipe *core.Pipe) {
	x.dist.Activated(pipe)
}

func (x *Xsub) XpipeTerminated(pipe *core.Pipe) {
	x.fq.PipeTerminated(pipe)
	x.dist.PipeTerminated(pipe)
}

func (x *Xsub) Xhiccuped(pipe *core.Pipe) {
	//  Send all the cached subscriptions to the hiccuped pipe.
	x.subscriptions.Apply(XsubSendSubscription, pipe)
	pipe.Flush()
}

func (x *Xsub) Xsetsockopt(option int, optval []byte) error {
	//  A value shorter than an int reads as 0.
	value := 0
	if len(optval) >= 4 {
		value = int(int32(binary.NativeEndian.Uint32(optval)))
	}

	if option == base.ZMQ_ONLY_FIRST_SUBSCRIBE {
		if len(optval) != 4 || value < 0 {
			return base.EINVAL
		}
		x.onlyFirstSubscribe = (value != 0)
		return nil
	} else if option == base.ZMQ_XSUB_VERBOSE_UNSUBSCRIBE {
		x.verboseUnsubs = (value != 0)
		return nil
	}
	return base.EINVAL
}

func (x *Xsub) Xgetsockopt(option int, optval []byte, optvallen *int) error {
	if option == base.ZMQ_TOPICS_COUNT {
		// make sure to use a multi-thread safe function to avoid race conditions with I/O threads
		// where subscriptions are processed:
		numSubscriptions := uint64(x.subscriptions.Size())

		return core.DoGetsockoptInt(optval, optvallen, int(numSubscriptions))
	}

	// room for future options here

	return base.EINVAL
}

func (x *Xsub) Xsend(msg *core.Msg) error {
	size := msg.Size()
	data := msg.Data()

	firstPart := !x.moreSend
	x.moreSend = (msg.Flags() & core.MsgMore) != 0

	if firstPart {
		x.processSubscribe = !x.onlyFirstSubscribe
	} else if !x.processSubscribe {
		//  User message sent upstream to XPUB socket
		return x.dist.SendToAll(msg)
	}

	if msg.IsSubscribe() || (size > 0 && data[0] == 1) {
		//  Process subscribe message
		//  This used to filter out duplicate subscriptions,
		//  however this is already done on the XPUB side and
		//  doing it here as well breaks ZMQ_XPUB_VERBOSE
		//  when there are forwarding devices involved.
		if !msg.IsSubscribe() {
			data = data[1:]
			size = size - 1
		}
		x.subscriptions.Add(data[:size])
		x.processSubscribe = true
		return x.dist.SendToAll(msg)
	}
	if msg.IsCancel() || (size > 0 && data[0] == 0) {
		//  Process unsubscribe message
		if !msg.IsCancel() {
			data = data[1:]
			size = size - 1
		}
		x.processSubscribe = true
		rmResult := x.subscriptions.Rm(data[:size])
		if rmResult || x.verboseUnsubs {
			return x.dist.SendToAll(msg)
		}
	} else {
		//  User message sent upstream to XPUB socket
		return x.dist.SendToAll(msg)
	}

	err := msg.Close()
	base.NoError(err)
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)

	return nil
}

func (x *Xsub) XhasOut() bool {
	//  Subscription can be added/removed anytime.
	return true
}

func (x *Xsub) Xrecv(msg *core.Msg) error {
	//  If there's already a message prepared by a previous call to zmq_poll,
	//  return it straight ahead.
	if x.hasMessage {
		err := msg.Move(&x.message)
		base.NoError(err)
		x.hasMessage = false
		x.moreRecv = (msg.Flags() & core.MsgMore) != 0
		return nil
	}

	//  TODO: This can result in infinite loop in the case of continuous
	//  stream of non-matching messages which breaks the non-blocking recv
	//  semantics.
	for {
		//  Get a message using fair queueing algorithm.
		err := x.fq.Recv(msg)

		//  If there's no message available, return immediately.
		//  The same when error occurs.
		if err != nil {
			return err
		}

		//  Check whether the message matches at least one subscription.
		//  Non-initial parts of the message are passed
		if x.moreRecv || !x.Options.Filter || x.Match(msg) {
			x.moreRecv = (msg.Flags() & core.MsgMore) != 0
			return nil
		}

		//  Message doesn't match. Pop any remaining parts of the message
		//  from the pipe.
		for (msg.Flags() & core.MsgMore) != 0 {
			err = x.fq.Recv(msg)
			base.NoError(err)
		}
	}
}

func (x *Xsub) XhasIn() bool {
	//  There are subsequent parts of the partly-read message available.
	if x.moreRecv {
		return true
	}

	//  If there's already a message prepared by a previous call to zmq_poll,
	//  return straight ahead.
	if x.hasMessage {
		return true
	}

	//  TODO: This can result in infinite loop in the case of continuous
	//  stream of non-matching messages.
	for {
		//  Get a message using fair queueing algorithm.
		err := x.fq.Recv(&x.message)

		//  If there's no message available, return immediately.
		//  The same when error occurs.
		if err != nil {
			base.ErrnoAssert(err == base.EAGAIN, err)
			return false
		}

		//  Check whether the message matches at least one subscription.
		if !x.Options.Filter || x.Match(&x.message) {
			x.hasMessage = true
			return true
		}

		//  Message doesn't match. Pop any remaining parts of the message
		//  from the pipe.
		for (x.message.Flags() & core.MsgMore) != 0 {
			err = x.fq.Recv(&x.message)
			base.NoError(err)
		}
	}
}

// Match checks whether the message matches at least one subscription.
func (x *Xsub) Match(msg *core.Msg) bool {
	matching := x.subscriptions.Check(msg.Data())

	return matching != x.Options.InvertMatching
}

// XsubSendSubscription is the function applied to the trie to send all the
// subsciptions upstream.
func XsubSendSubscription(data []byte, arg any) {
	pipe := arg.(*core.Pipe)

	//  Create the subscription message.
	var msg core.Msg
	err := msg.InitSubscribe(data)
	base.NoError(err)

	//  Send it to the pipe.
	sent := pipe.Write(&msg)
	//  If we reached the SNDHWM, and thus cannot send the subscription, drop
	//  the subscription message instead. This matches the behaviour of
	//  zmq_setsockopt(ZMQ_SUBSCRIBE, ...), which also drops subscriptions
	//  when the SNDHWM is reached.
	if !sent {
		msg.Close()
	}
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_XSUB, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewXsub(parent, tid, sid).SocketBase
	})
}
