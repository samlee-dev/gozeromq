package pub

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/xpub"
)

// Pub is a PUB socket.
type Pub struct {
	xpub.Xpub
}

func NewPub(parent *core.Ctx, tid uint32, sid int) *Pub {
	p := &Pub{}
	p.CtorPub(parent, tid, sid)
	return p
}

func (p *Pub) CtorPub(parent *core.Ctx, tid uint32, sid int) {
	p.Xpub.CtorXpub(parent, tid, sid)
	p.SetVirtualSocketBase(p)

	p.Options.Type = base.ZMQ_PUB
}

func (p *Pub) Delete() {
	p.Xpub.Delete()
}

//  Overrides of functions from SocketBase.

func (p *Pub) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)

	//  Don't delay pipe termination as there is no one
	//  to receive the delimiter.
	pipe.SetNodelay()

	p.Xpub.XattachPipe(pipe, subscribeToAll, locallyInitiated)
}

func (p *Pub) Xrecv(msg *core.Msg) error {
	//  Messages cannot be received from PUB socket.
	return base.ENOTSUP
}

func (p *Pub) XhasIn() bool {
	return false
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_PUB, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewPub(parent, tid, sid).SocketBase
	})
}
