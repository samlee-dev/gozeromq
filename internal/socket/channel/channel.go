package channel

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// Channel is a CHANNEL socket.
type Channel struct {
	core.SocketBase

	pipe *core.Pipe
}

func NewChannel(parent *core.Ctx, tid uint32, sid int) *Channel {
	c := &Channel{}
	c.CtorChannel(parent, tid, sid)
	return c
}

func (c *Channel) CtorChannel(parent *core.Ctx, tid uint32, sid int) {
	c.SocketBase.CtorSocketBase(parent, tid, sid, true)
	c.SetVirtualSocketBase(c)
	c.pipe = nil

	c.Options.Type = base.ZMQ_CHANNEL
}

func (c *Channel) Delete() {
	base.ZmqAssert(c.pipe == nil)

	c.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (c *Channel) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)

	//  ZMQ_PAIR socket can only be connected to a single peer.
	//  The socket rejects any further connection requests.
	if c.pipe == nil {
		c.pipe = pipe
	} else {
		pipe.Terminate(false)
	}
}

func (c *Channel) XpipeTerminated(pipe *core.Pipe) {
	if pipe == c.pipe {
		c.pipe = nil
	}
}

func (c *Channel) XreadActivated(pipe *core.Pipe) {
	//  There's just one pipe. No lists of active and inactive pipes.
	//  There's nothing to do here.
}

func (c *Channel) XwriteActivated(pipe *core.Pipe) {
	//  There's just one pipe. No lists of active and inactive pipes.
	//  There's nothing to do here.
}

func (c *Channel) Xsend(msg *core.Msg) error {
	//  CHANNEL sockets do not allow multipart data (ZMQ_SNDMORE)
	if (msg.Flags() & core.MsgMore) != 0 {
		return base.EINVAL
	}

	if c.pipe == nil || !c.pipe.Write(msg) {
		return base.EAGAIN
	}

	c.pipe.Flush()

	//  Detach the original message from the data buffer.
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)

	return nil
}

func (c *Channel) Xrecv(msg *core.Msg) error {
	//  Deallocate old content of the message.
	err := msg.Close()
	base.NoError(err)

	if c.pipe == nil {
		//  Initialise the output parameter to be a 0-byte message.
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)

		return base.EAGAIN
	}

	// Drop any messages with more flag
	read := c.pipe.Read(msg)
	for read && (msg.Flags()&core.MsgMore) != 0 {
		// drop all frames of the current multi-frame message
		read = c.pipe.Read(msg)

		for read && (msg.Flags()&core.MsgMore) != 0 {
			read = c.pipe.Read(msg)
		}

		// get the new message
		if read {
			read = c.pipe.Read(msg)
		}
	}

	if !read {
		//  Initialise the output parameter to be a 0-byte message.
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)

		return base.EAGAIN
	}

	return nil
}

func (c *Channel) XhasIn() bool {
	if c.pipe == nil {
		return false
	}

	return c.pipe.CheckRead()
}

func (c *Channel) XhasOut() bool {
	if c.pipe == nil {
		return false
	}

	return c.pipe.CheckWrite()
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_CHANNEL, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewChannel(parent, tid, sid).SocketBase
	})
}
