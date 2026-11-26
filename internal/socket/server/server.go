package server

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// serverOutpipe is an outbound pipe of a Server and its active flag.
type serverOutpipe struct {
	pipe   *core.Pipe
	active bool
}

// Server is a SERVER socket.
//
// TODO: This class uses O(n) scheduling. Rewrite it to use O(1) algorithm.
type Server struct {
	core.SocketBase

	//  Fair queueing object for inbound pipes.
	fq route.Fq

	//  Outbound pipes indexed by the peer IDs. The entries are stored by
	//  pointer so that they can be modified in place.
	outPipes map[uint32]*serverOutpipe

	//  Routing IDs are generated. It's a simple increment and wrap-over
	//  algorithm. This value is the next ID to use (if not used already).
	nextRoutingId uint32
}

func NewServer(parent *core.Ctx, tid uint32, sid int) *Server {
	s := &Server{}
	s.CtorServer(parent, tid, sid)
	return s
}

func (s *Server) CtorServer(parent *core.Ctx, tid uint32, sid int) {
	s.SocketBase.CtorSocketBase(parent, tid, sid, true)
	s.SetVirtualSocketBase(s)
	s.fq.CtorFq()
	s.outPipes = make(map[uint32]*serverOutpipe)
	s.nextRoutingId = base.GenerateRandom()

	s.Options.Type = base.ZMQ_SERVER
	s.Options.CanSendHelloMsg = true
	s.Options.CanRecvDisconnectMsg = true
}

func (s *Server) Delete() {
	base.ZmqAssert(len(s.outPipes) == 0)

	s.fq.Delete()
	s.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (s *Server) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)

	routingId := s.nextRoutingId
	s.nextRoutingId++
	if routingId == 0 {
		routingId = s.nextRoutingId //  Never use Routing ID zero
		s.nextRoutingId++
	}

	pipe.SetServerSocketRoutingId(routingId)
	//  Add the record into output pipes lookup table
	outpipe := &serverOutpipe{pipe, true}
	_, found := s.outPipes[routingId]
	ok := !found
	if ok {
		s.outPipes[routingId] = outpipe
	}
	base.ZmqAssert(ok)

	s.fq.Attach(pipe)
}

func (s *Server) XpipeTerminated(pipe *core.Pipe) {
	_, found := s.outPipes[pipe.ServerSocketRoutingId()]
	base.ZmqAssert(found)
	delete(s.outPipes, pipe.ServerSocketRoutingId())
	s.fq.PipeTerminated(pipe)
}

func (s *Server) XreadActivated(pipe *core.Pipe) {
	s.fq.Activated(pipe)
}

func (s *Server) XwriteActivated(pipe *core.Pipe) {
	var it *serverOutpipe
	for _, outpipe := range s.outPipes {
		if outpipe.pipe == pipe {
			it = outpipe
			break
		}
	}

	base.ZmqAssert(it != nil)
	base.ZmqAssert(!it.active)
	it.active = true
}

func (s *Server) Xsend(msg *core.Msg) error {
	//  SERVER sockets do not allow multipart data (ZMQ_SNDMORE)
	if msg.Flags()&core.MsgMore != 0 {
		return base.EINVAL
	}
	//  Find the pipe associated with the routing stored in the message.
	routingId := msg.RoutingId()
	it, found := s.outPipes[routingId]

	if found {
		if !it.pipe.CheckWrite() {
			it.active = false
			return base.EAGAIN
		}
	} else {
		return base.EHOSTUNREACH
	}

	//  Message might be delivered over inproc, so we reset routing id
	rc := msg.ResetRoutingId()
	base.ErrnoAssert(rc == 0, nil)

	ok := it.pipe.Write(msg)
	if !ok {
		// Message failed to send - we must close it ourselves.
		err := msg.Close()
		base.NoError(err)
	} else {
		it.pipe.Flush()
	}

	//  Detach the message from the data buffer.
	rc = msg.Init()
	base.ErrnoAssert(rc == 0, nil)

	return nil
}

func (s *Server) Xrecv(msg *core.Msg) error {
	var pipe *core.Pipe = nil
	err := s.fq.Recvpipe(msg, &pipe)

	// Drop any messages with more flag
	for err == nil && msg.Flags()&core.MsgMore != 0 {
		// drop all frames of the current multi-frame message
		err = s.fq.Recvpipe(msg, nil)

		for err == nil && msg.Flags()&core.MsgMore != 0 {
			err = s.fq.Recvpipe(msg, nil)
		}

		// get the new message
		if err == nil {
			err = s.fq.Recvpipe(msg, &pipe)
		}
	}

	if err != nil {
		return err
	}

	base.ZmqAssert(pipe != nil)

	routingId := pipe.ServerSocketRoutingId()
	msg.SetRoutingId(routingId)

	return nil
}

func (s *Server) XhasIn() bool {
	return s.fq.HasIn()
}

func (s *Server) XhasOut() bool {
	//  In theory, SERVER socket is always ready for writing. Whether actual
	//  attempt to write succeeds depends on which pipe the message is going
	//  to be routed to.
	return true
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_SERVER, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewServer(parent, tid, sid).SocketBase
	})
}
