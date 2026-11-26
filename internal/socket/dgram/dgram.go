package dgram

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// Dgram is a DGRAM socket.
type Dgram struct {
	core.SocketBase

	pipe *core.Pipe

	//  If true, more outgoing message parts are expected.
	moreOut bool
}

func NewDgram(parent *core.Ctx, tid uint32, sid int) *Dgram {
	d := &Dgram{}
	d.CtorDgram(parent, tid, sid)
	return d
}

func (d *Dgram) CtorDgram(parent *core.Ctx, tid uint32, sid int) {
	d.SocketBase.CtorSocketBase(parent, tid, sid, false)
	d.SetVirtualSocketBase(d)
	d.pipe = nil
	d.moreOut = false

	d.Options.Type = base.ZMQ_DGRAM
	d.Options.RawSocket = true
}

func (d *Dgram) Delete() {
	base.ZmqAssert(d.pipe == nil)

	d.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (d *Dgram) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)

	//  ZMQ_DGRAM socket can only be connected to a single peer.
	//  The socket rejects any further connection requests.
	if d.pipe == nil {
		d.pipe = pipe
	} else {
		pipe.Terminate(false)
	}
}

func (d *Dgram) XpipeTerminated(pipe *core.Pipe) {
	if pipe == d.pipe {
		d.pipe = nil
	}
}

func (d *Dgram) XreadActivated(pipe *core.Pipe) {
	//  There's just one pipe. No lists of active and inactive pipes.
	//  There's nothing to do here.
}

func (d *Dgram) XwriteActivated(pipe *core.Pipe) {
	//  There's just one pipe. No lists of active and inactive pipes.
	//  There's nothing to do here.
}

func (d *Dgram) Xsend(msg *core.Msg) error {
	// If there's no out pipe, just drop it.
	if d.pipe == nil {
		err := msg.Close()
		base.NoError(err)
		//  The message is dropped and the caller gets EAGAIN.
		return base.EAGAIN
	}

	//  If this is the first part of the message it's the ID of the
	//  peer to send the message to.
	if !d.moreOut {
		if (msg.Flags() & core.MsgMore) == 0 {
			return base.EINVAL
		}
	} else {
		//  dgram messages are two part only, reject part if more is set
		if (msg.Flags() & core.MsgMore) != 0 {
			return base.EINVAL
		}
	}

	// Push the message into the pipe.
	if !d.pipe.Write(msg) {
		return base.EAGAIN
	}

	if (msg.Flags() & core.MsgMore) == 0 {
		d.pipe.Flush()
	}

	// flip the more flag
	d.moreOut = !d.moreOut

	//  Detach the message from the data buffer.
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)

	return nil
}

func (d *Dgram) Xrecv(msg *core.Msg) error {
	//  Deallocate old content of the message.
	err := msg.Close()
	base.NoError(err)

	if d.pipe == nil || !d.pipe.Read(msg) {
		//  Initialise the output parameter to be a 0-byte message.
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)

		return base.EAGAIN
	}

	return nil
}

func (d *Dgram) XhasIn() bool {
	if d.pipe == nil {
		return false
	}

	return d.pipe.CheckRead()
}

func (d *Dgram) XhasOut() bool {
	if d.pipe == nil {
		return false
	}

	return d.pipe.CheckWrite()
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_DGRAM, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewDgram(parent, tid, sid).SocketBase
	})
}
