package gather

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// Gather is a GATHER socket.
type Gather struct {
	core.SocketBase

	//  Fair queueing object for inbound pipes.
	fq route.Fq
}

func NewGather(parent *core.Ctx, tid uint32, sid int) *Gather {
	g := &Gather{}
	g.CtorGather(parent, tid, sid)
	return g
}

func (g *Gather) CtorGather(parent *core.Ctx, tid uint32, sid int) {
	g.SocketBase.CtorSocketBase(parent, tid, sid, true)
	g.SetVirtualSocketBase(g)
	g.fq.CtorFq()

	g.Options.Type = base.ZMQ_GATHER
}

func (g *Gather) Delete() {
	g.fq.Delete()
	g.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (g *Gather) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)
	g.fq.Attach(pipe)
}

func (g *Gather) XreadActivated(pipe *core.Pipe) {
	g.fq.Activated(pipe)
}

func (g *Gather) XpipeTerminated(pipe *core.Pipe) {
	g.fq.PipeTerminated(pipe)
}

func (g *Gather) Xrecv(msg *core.Msg) error {
	err := g.fq.Recvpipe(msg, nil)

	// Drop any messages with more flag
	for err == nil && (msg.Flags()&core.MsgMore) != 0 {
		// drop all frames of the current multi-frame message
		err = g.fq.Recvpipe(msg, nil)

		for err == nil && (msg.Flags()&core.MsgMore) != 0 {
			err = g.fq.Recvpipe(msg, nil)
		}

		// get the new message
		if err == nil {
			err = g.fq.Recvpipe(msg, nil)
		}
	}

	return err
}

func (g *Gather) XhasIn() bool {
	return g.fq.HasIn()
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_GATHER, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewGather(parent, tid, sid).SocketBase
	})
}
