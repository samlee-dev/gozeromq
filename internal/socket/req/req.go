package req

import (
	"encoding/binary"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/dealer"
)

// Req is a REQ socket.
type Req struct {
	//  Scratch message for Xsend.
	scratch core.Msg

	dealer.Dealer

	//  If true, request was already sent and reply wasn't received yet or
	//  was received partially.
	receivingReply bool

	//  If true, we are starting to send/recv a message. The first part
	//  of the message must be empty message part (backtrace stack bottom).
	messageBegins bool

	//  The pipe the request was sent to and where the reply is expected.
	replyPipe *core.Pipe

	//  Whether request id frames shall be sent and expected.
	requestIdFramesEnabled bool

	//  The current request id. It is incremented every time before a new
	//  request is sent.
	requestId uint32

	//  If false, send() will reset its internal state and terminate the
	//  reply_pipe's connection instead of failing if a previous request is
	//  still pending.
	strict bool
}

func NewReq(parent *core.Ctx, tid uint32, sid int) *Req {
	r := &Req{}
	r.CtorReq(parent, tid, sid)
	return r
}

func (r *Req) CtorReq(parent *core.Ctx, tid uint32, sid int) {
	r.Dealer.CtorDealer(parent, tid, sid)
	r.SetVirtualSocketBase(r)
	r.receivingReply = false
	r.messageBegins = true
	r.replyPipe = nil
	r.requestIdFramesEnabled = false
	r.requestId = base.GenerateRandom()
	r.strict = true

	r.Options.Type = base.ZMQ_REQ
}

func (r *Req) Delete() {
	r.Dealer.Delete()
}

//  Overrides of functions from SocketBase.

func (r *Req) Xsend(msg *core.Msg) error {
	//  If we've sent a request and we still haven't got the reply,
	//  we can't send another request unless the strict option is disabled.
	if r.receivingReply {
		if r.strict {
			return base.EFSM
		}

		r.receivingReply = false
		r.messageBegins = true
	}

	//  First part of the request is the request routing id.
	if r.messageBegins {
		r.replyPipe = nil

		if r.requestIdFramesEnabled {
			r.requestId++

			var id core.Msg
			err := id.InitSize(4)
			binary.NativeEndian.PutUint32(id.Data(), r.requestId)
			base.NoError(err)
			id.SetFlags(core.MsgMore)

			err = r.Dealer.Sendpipe(&id, &r.replyPipe)
			if err != nil {
				//  EAGAINDROP from Sendpipe is reported as EAGAIN.
				if err == core.EAGAINDROP {
					return base.EAGAIN
				}
				return err
			}
		}

		//  A field, not a local: a local would escape (an allocation per
		//  request).
		bottom := &r.scratch
		rc := bottom.Init()
		base.ErrnoAssert(rc == 0, nil)
		bottom.SetFlags(core.MsgMore)

		err := r.Dealer.Sendpipe(bottom, &r.replyPipe)
		if err != nil {
			//  EAGAINDROP from Sendpipe is reported as EAGAIN.
			if err == core.EAGAINDROP {
				return base.EAGAIN
			}
			return err
		}
		base.ZmqAssert(r.replyPipe != nil)

		r.messageBegins = false

		// Eat all currently available messages before the request is fully
		// sent. This is done to avoid:
		//   REQ sends request to A, A replies, B replies too.
		//   A's reply was first and matches, that is used.
		//   An hour later REQ sends a request to B. B's old reply is used.
		drop := &r.scratch
		for {
			rc = drop.Init()
			base.ErrnoAssert(rc == 0, nil)
			if r.Dealer.Xrecv(drop) != nil {
				break
			}
			drop.Close()
		}
	}

	more := (msg.Flags() & core.MsgMore) != 0

	if err := r.Dealer.Xsend(msg); err != nil {
		return err
	}

	//  If the request was fully sent, flip the FSM into reply-receiving state.
	if !more {
		r.receivingReply = true
		r.messageBegins = true
	}

	return nil
}

func (r *Req) Xrecv(msg *core.Msg) error {
	//  If request wasn't send, we can't wait for reply.
	if !r.receivingReply {
		return base.EFSM
	}

	//  Skip messages until one with the right first frames is found.
	for r.messageBegins {
		//  If enabled, the first frame must have the correct request_id.
		if r.requestIdFramesEnabled {
			if err := r.RecvReplyPipe(msg); err != nil {
				return err
			}

			//  4 is the size of the uint32 request ID.
			if (msg.Flags()&core.MsgMore) == 0 || msg.Size() != 4 || binary.NativeEndian.Uint32(msg.Data()) != r.requestId {
				//  Skip the remaining frames and try the next message
				for (msg.Flags() & core.MsgMore) != 0 {
					err := r.RecvReplyPipe(msg)
					base.NoError(err)
				}
				continue
			}
		}

		//  The next frame must be 0.
		// TODO: Failing this check should also close the connection with the peer!
		if err := r.RecvReplyPipe(msg); err != nil {
			return err
		}

		if (msg.Flags()&core.MsgMore) == 0 || msg.Size() != 0 {
			//  Skip the remaining frames and try the next message
			for (msg.Flags() & core.MsgMore) != 0 {
				err := r.RecvReplyPipe(msg)
				base.NoError(err)
			}
			continue
		}

		r.messageBegins = false
	}

	if err := r.RecvReplyPipe(msg); err != nil {
		return err
	}

	//  If the reply is fully received, flip the FSM into request-sending state.
	if (msg.Flags() & core.MsgMore) == 0 {
		r.receivingReply = false
		r.messageBegins = true
	}

	return nil
}

func (r *Req) XhasIn() bool {
	//  TODO: Duplicates should be removed here.

	if !r.receivingReply {
		return false
	}

	return r.Dealer.XhasIn()
}

func (r *Req) XhasOut() bool {
	if r.receivingReply && r.strict {
		return false
	}

	return r.Dealer.XhasOut()
}

func (r *Req) Xsetsockopt(option int, optval []byte) error {
	isInt := len(optval) == 4
	value := 0
	if isInt {
		value = int(int32(binary.NativeEndian.Uint32(optval)))
	}

	switch option {
	case base.ZMQ_REQ_CORRELATE:
		if isInt && value >= 0 {
			r.requestIdFramesEnabled = (value != 0)
			return nil
		}

	case base.ZMQ_REQ_RELAXED:
		if isInt && value >= 0 {
			r.strict = (value == 0)
			return nil
		}

	default:
	}

	return r.Dealer.Xsetsockopt(option, optval)
}

func (r *Req) XpipeTerminated(pipe *core.Pipe) {
	if r.replyPipe == pipe {
		r.replyPipe = nil
	}
	r.Dealer.XpipeTerminated(pipe)
}

// RecvReplyPipe receives only from the pipe the request was sent to,
// discarding frames from other pipes.
func (r *Req) RecvReplyPipe(msg *core.Msg) error {
	for {
		var pipe *core.Pipe
		if err := r.Dealer.Recvpipe(msg, &pipe); err != nil {
			return err
		}
		if r.replyPipe == nil || pipe == r.replyPipe {
			return nil
		}
	}
}

// reqSessionState is the state of a ReqSession.
type reqSessionState int

const (
	ReqSessionBottom reqSessionState = iota
	ReqSessionRequestId
	ReqSessionBody
)

// ReqSession is the session of a REQ socket.
type ReqSession struct {
	core.SessionBase

	state reqSessionState
}

func NewReqSession(ioThread *core.IoThread, connect bool, socket *core.SocketBase, options *core.Options, addr *core.Address) *ReqSession {
	rs := &ReqSession{}
	rs.CtorReqSession(ioThread, connect, socket, options, addr)
	return rs
}

func (rs *ReqSession) CtorReqSession(ioThread *core.IoThread, connect bool, socket *core.SocketBase, options *core.Options, addr *core.Address) {
	rs.SessionBase.CtorSessionBase(ioThread, connect, socket, options, addr)
	rs.SetVirtualSessionBase(rs)
	rs.state = ReqSessionBottom
}

func (rs *ReqSession) Delete() {
	rs.SessionBase.Delete()
}

//  Overrides of the functions from SessionBase.

func (rs *ReqSession) PushMsg(msg *core.Msg) error {
	//  Ignore commands, they are processed by the engine and should not
	//  affect the state machine.
	if (msg.Flags() & core.MsgCommand) != 0 {
		return nil
	}

	switch rs.state {
	case ReqSessionBottom:
		if msg.Flags() == core.MsgMore {
			//  In case option ZMQ_CORRELATE is on, allow request_id to be
			//  transferred as first frame (would be too cumbersome to check
			//  whether the option is actually on or not).
			//  4 is the size of the uint32 request ID.
			if msg.Size() == 4 {
				rs.state = ReqSessionRequestId
				return rs.SessionBase.PushMsg(msg)
			}
			if msg.Size() == 0 {
				rs.state = ReqSessionBody
				return rs.SessionBase.PushMsg(msg)
			}
		}
	case ReqSessionRequestId:
		if msg.Flags() == core.MsgMore && msg.Size() == 0 {
			rs.state = ReqSessionBody
			return rs.SessionBase.PushMsg(msg)
		}
	case ReqSessionBody:
		if msg.Flags() == core.MsgMore {
			return rs.SessionBase.PushMsg(msg)
		}
		if msg.Flags() == 0 {
			rs.state = ReqSessionBottom
			return rs.SessionBase.PushMsg(msg)
		}
	}
	return base.EFAULT
}

func (rs *ReqSession) Reset() {
	rs.SessionBase.Reset()
	rs.state = ReqSessionBottom
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_REQ, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewReq(parent, tid, sid).SocketBase
	})
	core.RegisterSessionType(base.ZMQ_REQ, func(ioThread *core.IoThread, active bool, socket *core.SocketBase, options *core.Options, addr *core.Address) *core.SessionBase {
		return &NewReqSession(ioThread, active, socket, options, addr).SessionBase
	})
}
