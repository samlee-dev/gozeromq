package stream

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// Stream is a STREAM socket.
type Stream struct {
	core.RoutingSocketBase

	//  Fair queueing object for inbound pipes.
	fq route.Fq

	//  True iff there is a message held in the pre-fetch buffer.
	prefetched bool

	//  If true, the receiver got the message part with
	//  the peer's identity.
	routingIdSent bool

	//  Holds the prefetched identity.
	prefetchedRoutingId core.Msg

	//  Holds the prefetched message.
	prefetchedMsg core.Msg

	//  The pipe we are currently writing to.
	currentOut *core.Pipe

	//  If true, more outgoing message parts are expected.
	moreOut bool

	//  Routing IDs are generated. It's a simple increment and wrap-over
	//  algorithm. This value is the next ID to use (if not used already).
	nextIntegralRoutingId uint32
}

func NewStream(parent *core.Ctx, tid uint32, sid int) *Stream {
	s := &Stream{}
	s.CtorStream(parent, tid, sid)
	return s
}

func (s *Stream) CtorStream(parent *core.Ctx, tid uint32, sid int) {
	s.RoutingSocketBase.CtorRoutingSocketBase(parent, tid, sid)
	s.SetVirtualSocketBase(s)
	s.fq.CtorFq()
	s.prefetched = false
	s.routingIdSent = false
	s.currentOut = nil
	s.moreOut = false
	s.nextIntegralRoutingId = base.GenerateRandom()

	s.Options.Type = base.ZMQ_STREAM
	s.Options.RawSocket = true

	s.prefetchedRoutingId.Init()
	s.prefetchedMsg.Init()
}

func (s *Stream) Delete() {
	s.prefetchedRoutingId.Close()
	s.prefetchedMsg.Close()

	s.fq.Delete()
	s.RoutingSocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (s *Stream) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)

	s.IdentifyPeer(pipe, locallyInitiated)
	s.fq.Attach(pipe)
}

func (s *Stream) XpipeTerminated(pipe *core.Pipe) {
	s.EraseOutPipe(pipe)
	s.fq.PipeTerminated(pipe)
	// TODO Router calls pipe.Rollback() here; should this be done here as
	// well? then XpipeTerminated could be pulled up to RoutingSocketBase
	if pipe == s.currentOut {
		s.currentOut = nil
	}
}

func (s *Stream) XreadActivated(pipe *core.Pipe) {
	s.fq.Activated(pipe)
}

func (s *Stream) Xsend(msg *core.Msg) error {
	//  If this is the first part of the message it's the ID of the
	//  peer to send the message to.
	if !s.moreOut {
		base.ZmqAssert(s.currentOut == nil)

		//  If we have malformed message (prefix with no subsequent message)
		//  then just silently ignore it.
		//  TODO: The connections should be killed instead.
		if (msg.Flags() & core.MsgMore) != 0 {
			//  Find the pipe associated with the routing id stored in the prefix.
			//  If there's no such pipe return an error

			routingId := base.NewBlobReference(msg.Data())
			outPipe := s.LookupOutPipe(&routingId)

			if outPipe != nil {
				s.currentOut = outPipe.Pipe
				if !s.currentOut.CheckWrite() {
					outPipe.Active = false
					s.currentOut = nil
					return base.EAGAIN
				}
			} else {
				return base.EHOSTUNREACH
			}
		}

		//  Expect one more message frame.
		s.moreOut = true

		err := msg.Close()
		base.NoError(err)
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
		return nil
	}

	//  Ignore the MORE flag
	msg.ResetFlags(core.MsgMore)

	//  This is the last part of the message.
	s.moreOut = false

	//  Push the message into the pipe. If there's no out pipe, just drop it.
	if s.currentOut != nil {
		// Close the remote connection if user has asked to do so
		// by sending zero length message.
		// Pending messages in the pipe will be dropped (on receiving term- ack)
		if msg.Size() == 0 {
			s.currentOut.Terminate(false)
			err := msg.Close()
			base.NoError(err)
			rc := msg.Init()
			base.ErrnoAssert(rc == 0, nil)
			s.currentOut = nil
			return nil
		}
		ok := s.currentOut.Write(msg)
		if ok {
			s.currentOut.Flush()
		}
		s.currentOut = nil
	} else {
		err := msg.Close()
		base.NoError(err)
	}

	//  Detach the message from the data buffer.
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)

	return nil
}

func (s *Stream) Xsetsockopt(option int, optval []byte) error {
	switch option {
	case base.ZMQ_STREAM_NOTIFY:
		return core.DoSetsockoptIntAsBoolStrict(optval, &s.Options.RawNotify)

	default:
		return s.RoutingSocketBase.Xsetsockopt(option, optval)
	}
}

func (s *Stream) Xrecv(msg *core.Msg) error {
	if s.prefetched {
		if !s.routingIdSent {
			err := msg.Move(&s.prefetchedRoutingId)
			base.NoError(err)
			s.routingIdSent = true
		} else {
			err := msg.Move(&s.prefetchedMsg)
			base.NoError(err)
			s.prefetched = false
		}
		return nil
	}

	var pipe *core.Pipe
	err := s.fq.Recvpipe(&s.prefetchedMsg, &pipe)
	if err != nil {
		return err
	}

	base.ZmqAssert(pipe != nil)
	base.ZmqAssert((s.prefetchedMsg.Flags() & core.MsgMore) == 0)

	//  We have received a frame with TCP data.
	//  Rather than sending this frame, we keep it in prefetched
	//  buffer and send a frame with peer's ID.
	routingId := pipe.RoutingId()
	err = msg.Close()
	base.NoError(err)
	err = msg.InitSize(routingId.Size())
	base.NoError(err)

	// forward metadata (if any)
	metadata := s.prefetchedMsg.Metadata()
	if metadata != nil {
		msg.SetMetadata(metadata)
	}

	copy(msg.Data(), routingId.Data())
	msg.SetFlags(core.MsgMore)

	s.prefetched = true
	s.routingIdSent = true

	return nil
}

func (s *Stream) XhasIn() bool {
	//  We may already have a message pre-fetched.
	if s.prefetched {
		return true
	}

	//  Try to read the next message.
	//  The message, if read, is kept in the pre-fetch buffer.
	var pipe *core.Pipe
	err := s.fq.Recvpipe(&s.prefetchedMsg, &pipe)
	if err != nil {
		return false
	}

	base.ZmqAssert(pipe != nil)
	base.ZmqAssert((s.prefetchedMsg.Flags() & core.MsgMore) == 0)

	routingId := pipe.RoutingId()
	err = s.prefetchedRoutingId.InitSize(routingId.Size())
	base.NoError(err)

	// forward metadata (if any)
	metadata := s.prefetchedMsg.Metadata()
	if metadata != nil {
		s.prefetchedRoutingId.SetMetadata(metadata)
	}

	copy(s.prefetchedRoutingId.Data(), routingId.Data())
	s.prefetchedRoutingId.SetFlags(core.MsgMore)

	s.prefetched = true
	s.routingIdSent = false

	return true
}

func (s *Stream) XhasOut() bool {
	//  In theory, STREAM socket is always ready for writing. Whether actual
	//  attempt to write succeeds depends on which pipe the message is going
	//  to be routed to.
	return true
}

// IdentifyPeer generates peer's id and update lookup map
func (s *Stream) IdentifyPeer(pipe *core.Pipe, locallyInitiated bool) {
	//  Always assign routing id for raw-socket
	var buffer [5]byte
	buffer[0] = 0
	var routingId base.Blob
	if locallyInitiated && s.ConnectRoutingIdIsSet() {
		connectRoutingId := s.ExtractConnectRoutingId()
		routingId.Set([]byte(connectRoutingId))
		//  Not allowed to duplicate an existing rid
		base.ZmqAssert(!s.HasOutPipe(&routingId))
	} else {
		base.PutUint32(buffer[1:], s.nextIntegralRoutingId)
		s.nextIntegralRoutingId++
		routingId.Set(buffer[:])
		copy(s.Options.RoutingId[:], routingId.Data())
		s.Options.RoutingIdSize = uint8(routingId.Size())
	}
	pipe.SetRouterSocketRoutingId(&routingId)
	s.AddOutPipe(routingId, pipe)
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_STREAM, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewStream(parent, tid, sid).SocketBase
	})
}
