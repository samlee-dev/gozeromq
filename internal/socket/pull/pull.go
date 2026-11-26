package pull

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// Pull is a PULL socket.
type Pull struct {
	core.SocketBase

	//  Fair queueing object for inbound pipes.
	fq route.Fq
}

func NewPull(parent *core.Ctx, tid uint32, sid int) *Pull {
	p := &Pull{}
	p.CtorPull(parent, tid, sid)
	return p
}

func (p *Pull) CtorPull(parent *core.Ctx, tid uint32, sid int) {
	p.SocketBase.CtorSocketBase(parent, tid, sid, false)
	p.SetVirtualSocketBase(p)
	p.fq.CtorFq()

	p.Options.Type = base.ZMQ_PULL
}

func (p *Pull) Delete() {
	p.fq.Delete()
	p.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (p *Pull) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)
	p.fq.Attach(pipe)
}

func (p *Pull) XreadActivated(pipe *core.Pipe) {
	p.fq.Activated(pipe)
}

func (p *Pull) XpipeTerminated(pipe *core.Pipe) {
	p.fq.PipeTerminated(pipe)
}

func (p *Pull) Xrecv(msg *core.Msg) error {
	return p.fq.Recv(msg)
}

func (p *Pull) XhasIn() bool {
	return p.fq.HasIn()
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_PULL, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewPull(parent, tid, sid).SocketBase
	})
}
