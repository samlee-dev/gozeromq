package xpub

import (
	"encoding/binary"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
	"github.com/samlee-dev/gozeromq/internal/trie"
)

// Xpub is an XPUB socket.
type Xpub struct {
	core.SocketBase

	//  List of all subscriptions mapped to corresponding pipes.
	subscriptions trie.Mtrie

	//  List of manual subscriptions mapped to corresponding pipes.
	manualSubscriptions trie.Mtrie

	//  Distributor of messages holding the list of outbound pipes.
	dist route.Dist

	// If true, send all subscription messages upstream, not just
	// unique ones
	verboseSubs bool

	// If true, send all unsubscription messages upstream, not just
	// unique ones
	verboseUnsubs bool

	//  True if we are in the middle of sending a multi-part message.
	moreSend bool

	//  True if we are in the middle of receiving a multi-part message.
	moreRecv bool

	//  If true, subscribe and cancel messages are processed for the rest
	//  of multipart message.
	processSubscribe bool

	//  This option is enabled with ZMQ_ONLY_FIRST_SUBSCRIBE.
	//  If true, messages following subscribe/unsubscribe in a multipart
	//  message are treated as user data regardless of the first byte.
	onlyFirstSubscribe bool

	//  Drop messages if HWM reached, otherwise return with EAGAIN
	lossy bool

	//  Subscriptions will not bed added automatically, only after calling set option with ZMQ_SUBSCRIBE or ZMQ_UNSUBSCRIBE
	manual bool

	//  Send message to the last pipe, only used if xpub is on manual and after calling set option with ZMQ_SUBSCRIBE
	sendLastPipe bool

	//  Last pipe that sent subscription message, only used if xpub is on manual
	lastPipe *core.Pipe

	// Pipes that sent subscriptions messages that have not yet been processed, only used if xpub is on manual
	pendingPipes []*core.Pipe

	//  Welcome message to send to pipe when attached
	welcomeMsg core.Msg

	//  List of pending (un)subscriptions, ie. those that were already
	//  applied to the trie, but not yet received by the user.
	pendingData     []base.Blob
	pendingMetadata []*base.Metadata
	pendingFlags    []uint8
}

func NewXpub(parent *core.Ctx, tid uint32, sid int) *Xpub {
	x := &Xpub{}
	x.CtorXpub(parent, tid, sid)
	return x
}

func (x *Xpub) CtorXpub(parent *core.Ctx, tid uint32, sid int) {
	x.SocketBase.CtorSocketBase(parent, tid, sid, false)
	x.SetVirtualSocketBase(x)
	x.subscriptions.CtorGenericMtrie()
	x.manualSubscriptions.CtorGenericMtrie()
	x.dist.CtorDist()
	x.verboseSubs = false
	x.verboseUnsubs = false
	x.moreSend = false
	x.moreRecv = false
	x.processSubscribe = false
	x.onlyFirstSubscribe = false
	x.lossy = true
	x.manual = false
	x.sendLastPipe = false
	x.pendingPipes = nil
	x.pendingData = nil
	x.pendingMetadata = nil
	x.pendingFlags = nil

	x.lastPipe = nil
	x.Options.Type = base.ZMQ_XPUB
	x.welcomeMsg.Init()
}

func (x *Xpub) Delete() {
	x.welcomeMsg.Close()
	for it := range x.pendingMetadata {
		if x.pendingMetadata[it] != nil && x.pendingMetadata[it].DropRef() {
			x.pendingMetadata[it] = nil
		}
	}

	x.dist.Delete()
	x.manualSubscriptions.Delete()
	x.subscriptions.Delete()
	x.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (x *Xpub) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)
	x.dist.Attach(pipe)

	//  If subscribeToAll is specified, the caller would like to subscribe
	//  to all data on this pipe, implicitly.
	if subscribeToAll {
		x.subscriptions.Add(nil, pipe)
	}

	// if welcome message exists, send a copy of it
	if x.welcomeMsg.Size() > 0 {
		var copy core.Msg
		copy.Init()
		err := copy.Copy(&x.welcomeMsg)
		base.NoError(err)
		ok := pipe.Write(&copy)
		base.ZmqAssert(ok)
		pipe.Flush()
	}

	//  The pipe is active when attached. Let's read the subscriptions from
	//  it, if any.
	x.VSocketBase.XreadActivated(pipe)
}

func (x *Xpub) XreadActivated(pipe *core.Pipe) {
	//  There are some subscriptions waiting. Let's process them.
	var msg core.Msg
	for pipe.Read(&msg) {
		metadata := msg.Metadata()
		msgData := msg.Data()
		var data []byte
		size := 0
		subscribe := false
		isSubscribeOrCancel := false
		notify := false

		firstPart := !x.moreRecv
		x.moreRecv = (msg.Flags() & core.MsgMore) != 0

		if firstPart || x.processSubscribe {
			//  Apply the subscription to the trie
			if msg.IsSubscribe() || msg.IsCancel() {
				data = msg.CommandBody()
				size = msg.CommandBodySize()
				subscribe = msg.IsSubscribe()
				isSubscribeOrCancel = true
			} else if msg.Size() > 0 && (msgData[0] == 0 || msgData[0] == 1) {
				data = msgData[1:]
				size = msg.Size() - 1
				subscribe = msgData[0] == 1
				isSubscribeOrCancel = true
			}
		}

		if firstPart {
			x.processSubscribe = !x.onlyFirstSubscribe || isSubscribeOrCancel
		}

		if isSubscribeOrCancel {
			if x.manual {
				// Store manual subscription to use on termination
				if !subscribe {
					x.manualSubscriptions.Rm(data[:size], pipe)
				} else {
					x.manualSubscriptions.Add(data[:size], pipe)
				}

				x.pendingPipes = append(x.pendingPipes, pipe)
			} else {
				if !subscribe {
					rmResult := x.subscriptions.Rm(data[:size], pipe)
					//  TODO reconsider what to do if rmResult == trie.GenericMtrieNotFound
					notify = rmResult != trie.GenericMtrieValuesRemain || x.verboseUnsubs
				} else {
					firstAdded := x.subscriptions.Add(data[:size], pipe)
					notify = firstAdded || x.verboseSubs
				}
			}

			//  If the request was a new subscription, or the subscription
			//  was removed, or verbose mode or manual mode are enabled, store it
			//  so that it can be passed to the user on next recv call.
			if x.manual || (x.Options.Type == base.ZMQ_XPUB && notify) {
				//  ZMTP 3.1 hack: we need to support sub/cancel commands, but
				//  we can't give them back to userspace as it would be an API
				//  breakage since the payload of the message is completely
				//  different. Manually craft an old-style message instead.
				//  Although with other transports it would be possible to simply
				//  reuse the same buffer and prefix a 0/1 byte to the topic, with
				//  inproc the subscribe/cancel command string is not present in
				//  the message, so this optimization is not possible.
				//  The pushback makes a copy of the data array anyway, so the
				//  number of buffer copies does not change.
				notification := base.NewBlobSize(size + 1)
				if subscribe {
					notification.Data()[0] = 1
				} else {
					notification.Data()[0] = 0
				}
				copy(notification.Data()[1:], data[:size])

				x.pendingData = append(x.pendingData, notification)
				if metadata != nil {
					metadata.AddRef()
				}
				x.pendingMetadata = append(x.pendingMetadata, metadata)
				x.pendingFlags = append(x.pendingFlags, 0)
			}
		} else if x.Options.Type != base.ZMQ_PUB {
			//  Process user message coming upstream from xsub socket,
			//  but not if the type is PUB, which never processes user
			//  messages
			x.pendingData = append(x.pendingData, base.NewBlob(msgData[:msg.Size()]))
			if metadata != nil {
				metadata.AddRef()
			}
			x.pendingMetadata = append(x.pendingMetadata, metadata)
			x.pendingFlags = append(x.pendingFlags, msg.Flags())
		}

		msg.Close()
	}
}

func (x *Xpub) XwriteActivated(pipe *core.Pipe) {
	x.dist.Activated(pipe)
}

func (x *Xpub) Xsetsockopt(option int, optval []byte) error {
	if option == base.ZMQ_XPUB_VERBOSE || option == base.ZMQ_XPUB_VERBOSER || option == base.ZMQ_XPUB_MANUAL_LAST_VALUE || option == base.ZMQ_XPUB_NODROP || option == base.ZMQ_XPUB_MANUAL || option == base.ZMQ_ONLY_FIRST_SUBSCRIBE {
		//  4 is the size of an int option value.
		if len(optval) != 4 || int(int32(binary.NativeEndian.Uint32(optval))) < 0 {
			return base.EINVAL
		}
		value := int(int32(binary.NativeEndian.Uint32(optval)))
		if option == base.ZMQ_XPUB_VERBOSE {
			x.verboseSubs = (value != 0)
			x.verboseUnsubs = false
		} else if option == base.ZMQ_XPUB_VERBOSER {
			x.verboseSubs = (value != 0)
			x.verboseUnsubs = x.verboseSubs
		} else if option == base.ZMQ_XPUB_MANUAL_LAST_VALUE {
			x.manual = (value != 0)
			x.sendLastPipe = x.manual
		} else if option == base.ZMQ_XPUB_NODROP {
			x.lossy = (value == 0)
		} else if option == base.ZMQ_XPUB_MANUAL {
			x.manual = (value != 0)
		} else if option == base.ZMQ_ONLY_FIRST_SUBSCRIBE {
			x.onlyFirstSubscribe = (value != 0)
		}
	} else if option == base.ZMQ_SUBSCRIBE && x.manual {
		if x.lastPipe != nil {
			x.subscriptions.Add(optval, x.lastPipe)
		}
	} else if option == base.ZMQ_UNSUBSCRIBE && x.manual {
		if x.lastPipe != nil {
			x.subscriptions.Rm(optval, x.lastPipe)
		}
	} else if option == base.ZMQ_XPUB_WELCOME_MSG {
		x.welcomeMsg.Close()

		if len(optval) > 0 {
			err := x.welcomeMsg.InitSize(len(optval))
			base.NoError(err)

			data := x.welcomeMsg.Data()
			copy(data, optval)
		} else {
			x.welcomeMsg.Init()
		}
	} else {
		return base.EINVAL
	}
	return nil
}

func (x *Xpub) Xgetsockopt(option int, optval []byte, optvallen *int) error {
	if option == base.ZMQ_TOPICS_COUNT {
		// make sure to use a multi-thread safe function to avoid race conditions with I/O threads
		// where subscriptions are processed:
		return core.DoGetsockoptInt(optval, optvallen, int(x.subscriptions.NumPrefixes()))
	}

	// room for future options here

	return base.EINVAL
}

func xpubStub(data []byte, arg any) {
}

func (x *Xpub) XpipeTerminated(pipe *core.Pipe) {
	if x.manual {
		//  Remove the pipe from the trie and send corresponding manual
		//  unsubscriptions upstream.
		x.manualSubscriptions.RmValue(pipe, XpubSendUnsubscription, x, false)
		//  Remove pipe without actually sending the message as it was taken
		//  care of by the manual call above. subscriptions is the real mtrie,
		//  so the pipe must be removed from there or it will be left over.
		x.subscriptions.RmValue(pipe, xpubStub, nil, false)

		// In case the pipe is currently set as last we must clear it to prevent
		// subscriptions from being re-added.
		if pipe == x.lastPipe {
			x.lastPipe = nil
		}
	} else {
		//  Remove the pipe from the trie. If there are topics that nobody
		//  is interested in anymore, send corresponding unsubscriptions
		//  upstream.
		x.subscriptions.RmValue(pipe, XpubSendUnsubscription, x, !x.verboseUnsubs)
	}

	x.dist.PipeTerminated(pipe)
}

// XpubMarkAsMatching is the function applied to each matching pipe.
func XpubMarkAsMatching(pipe *core.Pipe, arg any) {
	x := arg.(*Xpub)
	x.dist.Match(pipe)
}

// XpubMarkLastPipeAsMatching is the function applied to match the last pipe.
func XpubMarkLastPipeAsMatching(pipe *core.Pipe, arg any) {
	x := arg.(*Xpub)
	if x.lastPipe == pipe {
		x.dist.Match(pipe)
	}
}

func (x *Xpub) Xsend(msg *core.Msg) error {
	msgMore := (msg.Flags() & core.MsgMore) != 0

	//  For the first part of multi-part message, find the matching pipes.
	if !x.moreSend {
		// Ensure nothing from previous failed attempt to send is left matched
		x.dist.Unmatch()

		if x.manual && x.lastPipe != nil && x.sendLastPipe {
			x.subscriptions.Match(msg.Data(), XpubMarkLastPipeAsMatching, x)
			x.lastPipe = nil
		} else {
			x.subscriptions.Match(msg.Data(), XpubMarkAsMatching, x)
		}
		// If inverted matching is used, reverse the selection now
		if x.Options.InvertMatching {
			x.dist.ReverseMatch()
		}
	}

	if x.lossy || x.dist.CheckHwm() {
		err := x.dist.SendToMatching(msg)
		if err == nil {
			//  If we are at the end of multi-part message we can mark
			//  all the pipes as non-matching.
			if !msgMore {
				x.dist.Unmatch()
			}
			x.moreSend = msgMore
			//  Yay, sent successfully
		}
		return err
	}
	return base.EAGAIN
}

func (x *Xpub) XhasOut() bool {
	return route.DistHasOut()
}

func (x *Xpub) Xrecv(msg *core.Msg) error {
	//  If there is at least one
	if len(x.pendingData) == 0 {
		return base.EAGAIN
	}

	// User is reading a message, set last_pipe and remove it from the deque
	if x.manual && len(x.pendingPipes) != 0 {
		x.lastPipe = x.pendingPipes[0]
		x.pendingPipes = x.pendingPipes[1:]

		// If the distributor doesn't know about this pipe it must have already
		// been terminated and thus we can't allow manual subscriptions.
		if x.lastPipe != nil && !x.dist.HasPipe(x.lastPipe) {
			x.lastPipe = nil
		}
	}

	err := msg.Close()
	base.NoError(err)
	err = msg.InitSize(x.pendingData[0].Size())
	base.NoError(err)
	copy(msg.Data(), x.pendingData[0].Data())

	// set metadata only if there is some
	if metadata := x.pendingMetadata[0]; metadata != nil {
		msg.SetMetadata(metadata)
		// Remove ref corresponding to vector placement
		metadata.DropRef()
	}

	msg.SetFlags(x.pendingFlags[0])
	x.pendingData = x.pendingData[1:]
	x.pendingMetadata = x.pendingMetadata[1:]
	x.pendingFlags = x.pendingFlags[1:]
	return nil
}

func (x *Xpub) XhasIn() bool {
	return len(x.pendingData) != 0
}

// XpubSendUnsubscription is the function applied to the trie to send all the
// subscriptions upstream.
func XpubSendUnsubscription(data []byte, arg any) {
	x := arg.(*Xpub)
	size := len(data)
	if x.Options.Type != base.ZMQ_PUB {
		//  Place the unsubscription to the queue of pending (un)subscriptions
		//  to be retrieved by the user later on.
		unsub := base.NewBlobSize(size + 1)
		unsub.Data()[0] = 0
		if size > 0 {
			copy(unsub.Data()[1:], data)
		}
		x.pendingData = append(x.pendingData, unsub)
		x.pendingMetadata = append(x.pendingMetadata, nil)
		x.pendingFlags = append(x.pendingFlags, 0)

		if x.manual {
			x.lastPipe = nil
			x.pendingPipes = append(x.pendingPipes, nil)
		}
	}
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_XPUB, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewXpub(parent, tid, sid).SocketBase
	})
}
