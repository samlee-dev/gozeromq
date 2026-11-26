package dealer

import (
	"encoding/binary"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// Dealer is a DEALER socket.
type Dealer struct {
	core.SocketBase

	//  Messages are fair-queued from inbound pipes. And load-balanced to
	//  the outbound pipes.
	fq route.Fq
	lb route.Lb

	// if true, send an empty message to every connected router peer
	probeRouter bool
}

func NewDealer(parent *core.Ctx, tid uint32, sid int) *Dealer {
	d := &Dealer{}
	d.CtorDealer(parent, tid, sid)
	return d
}

func (d *Dealer) CtorDealer(parent *core.Ctx, tid uint32, sid int) {
	d.SocketBase.CtorSocketBase(parent, tid, sid, false)
	d.SetVirtualSocketBase(d)
	d.fq.CtorFq()
	d.lb.CtorLb()
	d.probeRouter = false

	d.Options.Type = base.ZMQ_DEALER
	d.Options.CanSendHelloMsg = true
	d.Options.CanRecvHiccupMsg = true
}

func (d *Dealer) Delete() {
	d.lb.Delete()
	d.fq.Delete()
	d.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (d *Dealer) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)

	if d.probeRouter {
		var probeMsg core.Msg
		rc := probeMsg.Init()
		base.ErrnoAssert(rc == 0, nil)

		pipe.Write(&probeMsg)
		// zmq_assert (rc) is not applicable here, since it is not a bug.

		pipe.Flush()

		err := probeMsg.Close()
		base.NoError(err)
	}

	d.fq.Attach(pipe)
	d.lb.Attach(pipe)
}

func (d *Dealer) Xsetsockopt(option int, optval []byte) error {
	isInt := len(optval) == 4
	value := 0
	if isInt {
		value = int(int32(binary.NativeEndian.Uint32(optval)))
	}

	switch option {
	case base.ZMQ_PROBE_ROUTER:
		if isInt && value >= 0 {
			d.probeRouter = (value != 0)
			return nil
		}

	default:
	}

	return base.EINVAL
}

func (d *Dealer) Xsend(msg *core.Msg) error {
	return d.Sendpipe(msg, nil)
}

func (d *Dealer) Xrecv(msg *core.Msg) error {
	return d.Recvpipe(msg, nil)
}

func (d *Dealer) XhasIn() bool {
	return d.fq.HasIn()
}

func (d *Dealer) XhasOut() bool {
	return d.lb.HasOut()
}

func (d *Dealer) XreadActivated(pipe *core.Pipe) {
	d.fq.Activated(pipe)
}

func (d *Dealer) XwriteActivated(pipe *core.Pipe) {
	d.lb.Activated(pipe)
}

func (d *Dealer) XpipeTerminated(pipe *core.Pipe) {
	d.fq.PipeTerminated(pipe)
	d.lb.PipeTerminated(pipe)
}

//  Send and recv - knowing which pipe was used.

func (d *Dealer) Sendpipe(msg *core.Msg, pipe **core.Pipe) error {
	return d.lb.Sendpipe(msg, pipe)
}

func (d *Dealer) Recvpipe(msg *core.Msg, pipe **core.Pipe) error {
	return d.fq.Recvpipe(msg, pipe)
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_DEALER, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewDealer(parent, tid, sid).SocketBase
	})
}
