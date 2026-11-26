package pair

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// Pair is a PAIR socket.
type Pair struct {
	core.SocketBase

	pipe *core.Pipe
}

func NewPair(parent *core.Ctx, tid uint32, sid int) *Pair {
	p := &Pair{}
	p.CtorPair(parent, tid, sid)
	return p
}

func (p *Pair) CtorPair(parent *core.Ctx, tid uint32, sid int) {
	p.SocketBase.CtorSocketBase(parent, tid, sid, false)
	p.SetVirtualSocketBase(p)
	p.pipe = nil

	p.Options.Type = base.ZMQ_PAIR
}

func (p *Pair) Delete() {
	base.ZmqAssert(p.pipe == nil)

	p.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (p *Pair) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)

	//  ZMQ_PAIR socket can only be connected to a single peer.
	//  The socket rejects any further connection requests.
	if p.pipe == nil {
		p.pipe = pipe
	} else {
		pipe.Terminate(false)
	}
}

func (p *Pair) XpipeTerminated(pipe *core.Pipe) {
	if pipe == p.pipe {
		p.pipe = nil
	}
}

func (p *Pair) XreadActivated(pipe *core.Pipe) {
	//  There's just one pipe. No lists of active and inactive pipes.
	//  There's nothing to do here.
}

func (p *Pair) XwriteActivated(pipe *core.Pipe) {
	//  There's just one pipe. No lists of active and inactive pipes.
	//  There's nothing to do here.
}

func (p *Pair) Xsend(msg *core.Msg) error {
	if p.pipe == nil || !p.pipe.Write(msg) {
		return base.EAGAIN
	}

	if (msg.Flags() & core.MsgMore) == 0 {
		p.pipe.Flush()
	}

	//  Detach the original message from the data buffer.
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)

	return nil
}

func (p *Pair) Xrecv(msg *core.Msg) error {
	//  Deallocate old content of the message.
	err := msg.Close()
	base.NoError(err)

	if p.pipe == nil || !p.pipe.Read(msg) {
		//  Initialise the output parameter to be a 0-byte message.
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)

		return base.EAGAIN
	}
	return nil
}

func (p *Pair) XhasIn() bool {
	if p.pipe == nil {
		return false
	}

	return p.pipe.CheckRead()
}

func (p *Pair) XhasOut() bool {
	if p.pipe == nil {
		return false
	}

	return p.pipe.CheckWrite()
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_PAIR, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewPair(parent, tid, sid).SocketBase
	})
}
