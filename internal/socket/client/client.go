package client

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// Client is a CLIENT socket.
type Client struct {
	core.SocketBase

	//  Messages are fair-queued from inbound pipes. And load-balanced to
	//  the outbound pipes.
	fq route.Fq
	lb route.Lb
}

func NewClient(parent *core.Ctx, tid uint32, sid int) *Client {
	c := &Client{}
	c.CtorClient(parent, tid, sid)
	return c
}

func (c *Client) CtorClient(parent *core.Ctx, tid uint32, sid int) {
	c.SocketBase.CtorSocketBase(parent, tid, sid, true)
	c.SetVirtualSocketBase(c)
	c.fq.CtorFq()
	c.lb.CtorLb()

	c.Options.Type = base.ZMQ_CLIENT
	c.Options.CanSendHelloMsg = true
	c.Options.CanRecvHiccupMsg = true
}

func (c *Client) Delete() {
	c.lb.Delete()
	c.fq.Delete()
	c.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (c *Client) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)

	c.fq.Attach(pipe)
	c.lb.Attach(pipe)
}

func (c *Client) Xsend(msg *core.Msg) error {
	//  CLIENT sockets do not allow multipart data (ZMQ_SNDMORE)
	if msg.Flags()&core.MsgMore != 0 {
		return base.EINVAL
	}
	return c.lb.Sendpipe(msg, nil)
}

func (c *Client) Xrecv(msg *core.Msg) error {
	err := c.fq.Recvpipe(msg, nil)

	// Drop any messages with more flag
	for err == nil && msg.Flags()&core.MsgMore != 0 {
		// drop all frames of the current multi-frame message
		err = c.fq.Recvpipe(msg, nil)

		for err == nil && msg.Flags()&core.MsgMore != 0 {
			err = c.fq.Recvpipe(msg, nil)
		}

		// get the new message
		if err == nil {
			err = c.fq.Recvpipe(msg, nil)
		}
	}

	return err
}

func (c *Client) XhasIn() bool {
	return c.fq.HasIn()
}

func (c *Client) XhasOut() bool {
	return c.lb.HasOut()
}

func (c *Client) XreadActivated(pipe *core.Pipe) {
	c.fq.Activated(pipe)
}

func (c *Client) XwriteActivated(pipe *core.Pipe) {
	c.lb.Activated(pipe)
}

func (c *Client) XpipeTerminated(pipe *core.Pipe) {
	c.fq.PipeTerminated(pipe)
	c.lb.PipeTerminated(pipe)
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_CLIENT, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewClient(parent, tid, sid).SocketBase
	})
}
