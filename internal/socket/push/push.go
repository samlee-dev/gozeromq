package push

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// Push is a PUSH socket.
type Push struct {
	core.SocketBase

	//  Load balancer managing the outbound pipes.
	lb route.Lb
}

func NewPush(parent *core.Ctx, tid uint32, sid int) *Push {
	p := &Push{}
	p.CtorPush(parent, tid, sid)
	return p
}

func (p *Push) CtorPush(parent *core.Ctx, tid uint32, sid int) {
	p.SocketBase.CtorSocketBase(parent, tid, sid, false)
	p.SetVirtualSocketBase(p)
	p.lb.CtorLb()

	p.Options.Type = base.ZMQ_PUSH
}

func (p *Push) Delete() {
	p.lb.Delete()
	p.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (p *Push) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	//  Don't delay pipe termination as there is no one
	//  to receive the delimiter.
	pipe.SetNodelay()

	base.ZmqAssert(pipe != nil)
	p.lb.Attach(pipe)
}

func (p *Push) XwriteActivated(pipe *core.Pipe) {
	p.lb.Activated(pipe)
}

func (p *Push) XpipeTerminated(pipe *core.Pipe) {
	p.lb.PipeTerminated(pipe)
}

func (p *Push) Xsend(msg *core.Msg) error {
	return p.lb.Send(msg)
}

func (p *Push) XhasOut() bool {
	return p.lb.HasOut()
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_PUSH, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewPush(parent, tid, sid).SocketBase
	})
}
