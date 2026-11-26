package rep

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/router"
)

// Rep is a REP socket.
type Rep struct {
	router.Router

	//  If true, we are in process of sending the reply. If false we are
	//  in process of receiving a request.
	sendingReply bool

	//  If true, we are starting to receive a request. The beginning
	//  of the request is the backtrace stack.
	requestBegins bool
}

func NewRep(parent *core.Ctx, tid uint32, sid int) *Rep {
	r := &Rep{}
	r.CtorRep(parent, tid, sid)
	return r
}

func (r *Rep) CtorRep(parent *core.Ctx, tid uint32, sid int) {
	r.Router.CtorRouter(parent, tid, sid)
	r.SetVirtualSocketBase(r)
	r.sendingReply = false
	r.requestBegins = true

	r.Options.Type = base.ZMQ_REP
}

func (r *Rep) Delete() {
	r.Router.Delete()
}

//  Overrides of functions from SocketBase.

func (r *Rep) Xsend(msg *core.Msg) error {
	//  If we are in the middle of receiving a request, we cannot send reply.
	if !r.sendingReply {
		return base.EFSM
	}

	more := (msg.Flags() & core.MsgMore) != 0

	//  Push message to the reply pipe.
	if err := r.Router.Xsend(msg); err != nil {
		return err
	}

	//  If the reply is complete flip the FSM back to request receiving state.
	if !more {
		r.sendingReply = false
	}

	return nil
}

func (r *Rep) Xrecv(msg *core.Msg) error {
	//  If we are in middle of sending a reply, we cannot receive next request.
	if r.sendingReply {
		return base.EFSM
	}

	//  First thing to do when receiving a request is to copy all the labels
	//  to the reply pipe.
	if r.requestBegins {
		for {
			err := r.Router.Xrecv(msg)
			if err != nil {
				return err
			}

			if (msg.Flags() & core.MsgMore) != 0 {
				//  Empty message part delimits the traceback stack.
				bottom := (msg.Size() == 0)

				//  Push it to the reply pipe.
				err = r.Router.Xsend(msg)
				base.NoError(err)

				if bottom {
					break
				}
			} else {
				//  If the traceback stack is malformed, discard anything
				//  already sent to pipe (we're at end of invalid message).
				err = r.Router.Rollback()
				base.NoError(err)
			}
		}
		r.requestBegins = false
	}

	//  Get next message part to return to the user.
	if err := r.Router.Xrecv(msg); err != nil {
		return err
	}

	//  If whole request is read, flip the FSM to reply-sending state.
	if (msg.Flags() & core.MsgMore) == 0 {
		r.sendingReply = true
		r.requestBegins = true
	}

	return nil
}

func (r *Rep) XhasIn() bool {
	if r.sendingReply {
		return false
	}

	return r.Router.XhasIn()
}

func (r *Rep) XhasOut() bool {
	if !r.sendingReply {
		return false
	}

	return r.Router.XhasOut()
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_REP, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewRep(parent, tid, sid).SocketBase
	})
}
