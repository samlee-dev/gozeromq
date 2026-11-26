package router

import (
	"encoding/binary"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// Router is a ROUTER socket.
//
// TODO: This class uses O(n) scheduling. Rewrite it to use O(1) algorithm.
type Router struct {
	core.RoutingSocketBase

	//  Fair queueing object for inbound pipes.
	fq route.Fq

	//  True iff there is a message held in the pre-fetch buffer.
	prefetched bool

	//  If true, the receiver got the message part with
	//  the peer's identity.
	routingIdSent bool

	//  Holds the prefetched identity.
	prefetchedId core.Msg

	//  Holds the prefetched message.
	prefetchedMsg core.Msg

	//  The pipe we are currently reading from
	currentIn *core.Pipe

	//  Should current_in should be terminate after all parts received?
	terminateCurrentIn bool

	//  If true, more incoming message parts are expected.
	moreIn bool

	//  We keep a set of pipes that have not been identified yet.
	anonymousPipes map[*core.Pipe]struct{}

	//  The pipe we are currently writing to.
	currentOut *core.Pipe

	//  If true, more outgoing message parts are expected.
	moreOut bool

	//  Routing IDs are generated. It's a simple increment and wrap-over
	//  algorithm. This value is the next ID to use (if not used already).
	nextIntegralRoutingId uint32

	// If true, report EAGAIN to the caller instead of silently dropping
	// the message targeting an unknown peer.
	mandatory bool
	rawSocket bool

	// if true, send an empty message to every connected router peer
	probeRouter bool

	// If true, the router will reassign an identity upon encountering a
	// name collision. The new pipe will take the identity, the old pipe
	// will be terminated.
	handover bool
}

func NewRouter(parent *core.Ctx, tid uint32, sid int) *Router {
	r := &Router{}
	r.CtorRouter(parent, tid, sid)
	return r
}

func (r *Router) CtorRouter(parent *core.Ctx, tid uint32, sid int) {
	r.RoutingSocketBase.CtorRoutingSocketBase(parent, tid, sid)
	r.SetVirtualSocketBase(r)
	r.fq.CtorFq()
	r.prefetched = false
	r.routingIdSent = false
	r.currentIn = nil
	r.terminateCurrentIn = false
	r.moreIn = false
	r.anonymousPipes = make(map[*core.Pipe]struct{})
	r.currentOut = nil
	r.moreOut = false
	r.nextIntegralRoutingId = base.GenerateRandom()
	r.mandatory = false
	//  raw_socket functionality in ROUTER is deprecated
	r.rawSocket = false
	r.probeRouter = false
	r.handover = false

	r.Options.Type = base.ZMQ_ROUTER
	r.Options.RecvRoutingId = true
	r.Options.RawSocket = false
	r.Options.CanSendHelloMsg = true
	r.Options.CanRecvDisconnectMsg = true

	r.prefetchedId.Init()
	r.prefetchedMsg.Init()
}

func (r *Router) Delete() {
	base.ZmqAssert(len(r.anonymousPipes) == 0)
	r.prefetchedId.Close()
	r.prefetchedMsg.Close()

	r.fq.Delete()
	r.RoutingSocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (r *Router) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)

	if r.probeRouter {
		var probeMsg core.Msg
		rc := probeMsg.Init()
		base.ErrnoAssert(rc == 0, nil)

		pipe.Write(&probeMsg)
		// zmq_assert (rc) is not applicable here, since it is not a bug.

		pipe.Flush()

		err := probeMsg.Close()
		base.NoError(err)
	}

	routingIdOk := r.IdentifyPeer(pipe, locallyInitiated)
	if routingIdOk {
		r.fq.Attach(pipe)
	} else {
		r.anonymousPipes[pipe] = struct{}{}
	}
}

func (r *Router) Xsetsockopt(option int, optval []byte) error {
	isInt := len(optval) == 4
	value := 0
	if isInt {
		value = int(int32(binary.NativeEndian.Uint32(optval)))
	}

	switch option {
	case base.ZMQ_ROUTER_RAW:
		if isInt && value >= 0 {
			r.rawSocket = (value != 0)
			if r.rawSocket {
				r.Options.RecvRoutingId = false
				r.Options.RawSocket = true
			}
			return nil
		}

	case base.ZMQ_ROUTER_MANDATORY:
		if isInt && value >= 0 {
			r.mandatory = (value != 0)
			return nil
		}

	case base.ZMQ_PROBE_ROUTER:
		if isInt && value >= 0 {
			r.probeRouter = (value != 0)
			return nil
		}

	case base.ZMQ_ROUTER_HANDOVER:
		if isInt && value >= 0 {
			r.handover = (value != 0)
			return nil
		}

	case base.ZMQ_ROUTER_NOTIFY:
		if isInt && value >= 0 && value <= (base.ZMQ_NOTIFY_CONNECT|base.ZMQ_NOTIFY_DISCONNECT) {
			r.Options.RouterNotify = value
			return nil
		}

	default:
		return r.RoutingSocketBase.Xsetsockopt(option, optval)
	}
	return base.EINVAL
}

func (r *Router) XpipeTerminated(pipe *core.Pipe) {
	_, found := r.anonymousPipes[pipe]
	delete(r.anonymousPipes, pipe)
	if !found {
		r.EraseOutPipe(pipe)
		r.fq.PipeTerminated(pipe)
		pipe.Rollback()
		if pipe == r.currentOut {
			r.currentOut = nil
		}
	}
}

func (r *Router) XreadActivated(pipe *core.Pipe) {
	_, found := r.anonymousPipes[pipe]
	if !found {
		r.fq.Activated(pipe)
	} else {
		routingIdOk := r.IdentifyPeer(pipe, false)
		if routingIdOk {
			delete(r.anonymousPipes, pipe)
			r.fq.Attach(pipe)
		}
	}
}

func (r *Router) Xsend(msg *core.Msg) error {
	//  If this is the first part of the message it's the ID of the
	//  peer to send the message to.
	if !r.moreOut {
		base.ZmqAssert(r.currentOut == nil)

		//  If we have malformed message (prefix with no subsequent message)
		//  then just silently ignore it.
		//  TODO: The connections should be killed instead.
		if (msg.Flags() & core.MsgMore) != 0 {
			r.moreOut = true

			//  Find the pipe associated with the routing id stored in the prefix.
			//  If there's no such pipe just silently ignore the message, unless
			//  router_mandatory is set.
			routingId := base.NewBlobReference(msg.Data())
			outPipe := r.LookupOutPipe(&routingId)

			if outPipe != nil {
				r.currentOut = outPipe.Pipe

				// Check whether pipe is closed or not
				if !r.currentOut.CheckWrite() {
					// Check whether pipe is full or not
					pipeFull := !r.currentOut.CheckHwm()
					outPipe.Active = false
					r.currentOut = nil

					if r.mandatory {
						r.moreOut = false
						if pipeFull {
							return base.EAGAIN
						} else {
							return base.EHOSTUNREACH
						}
					}
				}
			} else if r.mandatory {
				r.moreOut = false
				return base.EHOSTUNREACH
			}
		}

		err := msg.Close()
		base.NoError(err)
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
		return nil
	}

	//  Ignore the MORE flag for raw-sock or assert?
	if r.Options.RawSocket {
		msg.ResetFlags(core.MsgMore)
	}

	//  Check whether this is the last part of the message.
	r.moreOut = (msg.Flags() & core.MsgMore) != 0

	//  Push the message into the pipe. If there's no out pipe, just drop it.
	if r.currentOut != nil {
		// Close the remote connection if user has asked to do so
		// by sending zero length message.
		// Pending messages in the pipe will be dropped (on receiving term- ack)
		if r.rawSocket && msg.Size() == 0 {
			r.currentOut.Terminate(false)
			err := msg.Close()
			base.NoError(err)
			rc := msg.Init()
			base.ErrnoAssert(rc == 0, nil)
			r.currentOut = nil
			return nil
		}

		ok := r.currentOut.Write(msg)
		if !ok {
			// Message failed to send - we must close it ourselves.
			err := msg.Close()
			base.NoError(err)
			// HWM was checked before, so the pipe must be gone. Roll back
			// messages that were piped, for example REP labels.
			r.currentOut.Rollback()
			r.currentOut = nil
		} else {
			if !r.moreOut {
				r.currentOut.Flush()
				r.currentOut = nil
			}
		}
	} else {
		err := msg.Close()
		base.NoError(err)
	}

	//  Detach the message from the data buffer.
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)

	return nil
}

func (r *Router) Xrecv(msg *core.Msg) error {
	if r.prefetched {
		if !r.routingIdSent {
			err := msg.Move(&r.prefetchedId)
			base.NoError(err)
			r.routingIdSent = true
		} else {
			err := msg.Move(&r.prefetchedMsg)
			base.NoError(err)
			r.prefetched = false
		}
		r.moreIn = (msg.Flags() & core.MsgMore) != 0

		if !r.moreIn {
			if r.terminateCurrentIn {
				r.currentIn.Terminate(true)
				r.terminateCurrentIn = false
			}
			r.currentIn = nil
		}
		return nil
	}

	var pipe *core.Pipe
	err := r.fq.Recvpipe(msg, &pipe)

	//  It's possible that we receive peer's routing id. That happens
	//  after reconnection. The current implementation assumes that
	//  the peer always uses the same routing id.
	for err == nil && msg.IsRoutingId() {
		err = r.fq.Recvpipe(msg, &pipe)
	}

	if err != nil {
		return err
	}

	base.ZmqAssert(pipe != nil)

	//  If we are in the middle of reading a message, just return the next part.
	if r.moreIn {
		r.moreIn = (msg.Flags() & core.MsgMore) != 0

		if !r.moreIn {
			if r.terminateCurrentIn {
				r.currentIn.Terminate(true)
				r.terminateCurrentIn = false
			}
			r.currentIn = nil
		}
	} else {
		//  We are at the beginning of a message.
		//  Keep the message part we have in the prefetch buffer
		//  and return the ID of the peer instead.
		err = r.prefetchedMsg.Move(msg)
		base.NoError(err)
		r.prefetched = true
		r.currentIn = pipe

		routingId := pipe.RoutingId()
		err = msg.InitSize(routingId.Size())
		base.NoError(err)
		copy(msg.Data(), routingId.Data())
		msg.SetFlags(core.MsgMore)
		if r.prefetchedMsg.Metadata() != nil {
			msg.SetMetadata(r.prefetchedMsg.Metadata())
		}
		r.routingIdSent = true
	}

	return nil
}

// Rollback any message parts that were sent but not yet flushed.
func (r *Router) Rollback() error {
	if r.currentOut != nil {
		r.currentOut.Rollback()
		r.currentOut = nil
		r.moreOut = false
	}
	return nil
}

func (r *Router) XhasIn() bool {
	//  If we are in the middle of reading the messages, there are
	//  definitely more parts available.
	if r.moreIn {
		return true
	}

	//  We may already have a message pre-fetched.
	if r.prefetched {
		return true
	}

	//  Try to read the next message.
	//  The message, if read, is kept in the pre-fetch buffer.
	var pipe *core.Pipe
	err := r.fq.Recvpipe(&r.prefetchedMsg, &pipe)

	//  It's possible that we receive peer's routing id. That happens
	//  after reconnection. The current implementation assumes that
	//  the peer always uses the same routing id.
	//  TODO: handle the situation when the peer changes its routing id.
	for err == nil && r.prefetchedMsg.IsRoutingId() {
		err = r.fq.Recvpipe(&r.prefetchedMsg, &pipe)
	}

	if err != nil {
		return false
	}

	base.ZmqAssert(pipe != nil)

	routingId := pipe.RoutingId()
	err = r.prefetchedId.InitSize(routingId.Size())
	base.NoError(err)
	copy(r.prefetchedId.Data(), routingId.Data())
	r.prefetchedId.SetFlags(core.MsgMore)
	if r.prefetchedMsg.Metadata() != nil {
		r.prefetchedId.SetMetadata(r.prefetchedMsg.Metadata())
	}

	r.prefetched = true
	r.routingIdSent = false
	r.currentIn = pipe

	return true
}

func checkPipeHwm(pipe *core.Pipe) bool {
	return pipe.CheckHwm()
}

func (r *Router) XhasOut() bool {
	//  In theory, ROUTER socket is always ready for writing (except when
	//  MANDATORY is set). Whether actual attempt to write succeeds depends
	//  on which pipe the message is going to be routed to.

	if !r.mandatory {
		return true
	}

	return r.AnyOfOutPipes(checkPipeHwm)
}

func (r *Router) PeerState(routingId []byte) (int, error) {
	res := 0

	// TODO remove the const_cast, see comment in lookup_out_pipe
	routingIdBlob := base.NewBlobReference(routingId)
	outPipe := r.LookupOutPipe(&routingIdBlob)
	if outPipe == nil {
		return -1, base.EHOSTUNREACH
	}

	if outPipe.Pipe.CheckHwm() {
		res |= base.ZMQ_POLLOUT
	}

	/** \todo does it make any sense to check the inpipe as well? */

	return res, nil
}

// IdentifyPeer receives peer id and update lookup map
func (r *Router) IdentifyPeer(pipe *core.Pipe, locallyInitiated bool) bool {
	var msg core.Msg
	var routingId base.Blob

	if locallyInitiated && r.ConnectRoutingIdIsSet() {
		connectRoutingId := r.ExtractConnectRoutingId()
		routingId.Set([]byte(connectRoutingId))
		//  Not allowed to duplicate an existing rid
		base.ZmqAssert(!r.HasOutPipe(&routingId))
	} else if r.Options.RawSocket { //  Always assign an integral routing id for raw-socket
		var buf [5]byte
		buf[0] = 0
		binary.BigEndian.PutUint32(buf[1:], r.nextIntegralRoutingId)
		r.nextIntegralRoutingId++
		routingId.Set(buf[:])
	} else if !r.Options.RawSocket {
		//  Pick up handshake cases and also case where next integral routing id is set
		msg.Init()
		ok := pipe.Read(&msg)
		if !ok {
			return false
		}

		if msg.Size() == 0 {
			//  Fall back on the auto-generation
			var buf [5]byte
			buf[0] = 0
			binary.BigEndian.PutUint32(buf[1:], r.nextIntegralRoutingId)
			r.nextIntegralRoutingId++
			routingId.Set(buf[:])
			msg.Close()
		} else {
			routingId.Set(msg.Data())
			msg.Close()

			//  Try to remove an existing routing id entry to allow the new
			//  connection to take the routing id.
			existingOutpipe := r.LookupOutPipe(&routingId)

			if existingOutpipe != nil {
				if !r.handover {
					//  Ignore peers with duplicate ID
					return false
				}

				//  We will allow the new connection to take over this
				//  routing id. Temporarily assign a new routing id to the
				//  existing pipe so we can terminate it asynchronously.
				var buf [5]byte
				buf[0] = 0
				binary.BigEndian.PutUint32(buf[1:], r.nextIntegralRoutingId)
				r.nextIntegralRoutingId++
				newRoutingId := base.NewBlob(buf[:])

				oldPipe := existingOutpipe.Pipe

				r.EraseOutPipe(oldPipe)
				oldPipe.SetRouterSocketRoutingId(&newRoutingId)
				r.AddOutPipe(newRoutingId, oldPipe)

				if oldPipe == r.currentIn {
					r.terminateCurrentIn = true
				} else {
					oldPipe.Terminate(true)
				}
			}
		}
	}

	pipe.SetRouterSocketRoutingId(&routingId)
	r.AddOutPipe(routingId, pipe)

	return true
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_ROUTER, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewRouter(parent, tid, sid).SocketBase
	})
}
