package scatter

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// Scatter is a SCATTER socket.
type Scatter struct {
	core.SocketBase

	//  Load balancer managing the outbound pipes.
	lb route.Lb
}

func NewScatter(parent *core.Ctx, tid uint32, sid int) *Scatter {
	s := &Scatter{}
	s.CtorScatter(parent, tid, sid)
	return s
}

func (s *Scatter) CtorScatter(parent *core.Ctx, tid uint32, sid int) {
	s.SocketBase.CtorSocketBase(parent, tid, sid, true)
	s.SetVirtualSocketBase(s)
	s.lb.CtorLb()

	s.Options.Type = base.ZMQ_SCATTER
}

func (s *Scatter) Delete() {
	s.lb.Delete()
	s.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (s *Scatter) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	//  Don't delay pipe termination as there is no one
	//  to receive the delimiter.
	pipe.SetNodelay()

	base.ZmqAssert(pipe != nil)
	s.lb.Attach(pipe)
}

func (s *Scatter) XwriteActivated(pipe *core.Pipe) {
	s.lb.Activated(pipe)
}

func (s *Scatter) XpipeTerminated(pipe *core.Pipe) {
	s.lb.PipeTerminated(pipe)
}

func (s *Scatter) Xsend(msg *core.Msg) error {
	//  SCATTER sockets do not allow multipart data (ZMQ_SNDMORE)
	if (msg.Flags() & core.MsgMore) != 0 {
		return base.EINVAL
	}

	return s.lb.Send(msg)
}

func (s *Scatter) XhasOut() bool {
	return s.lb.HasOut()
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_SCATTER, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewScatter(parent, tid, sid).SocketBase
	})
}
