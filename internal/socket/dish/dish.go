package dish

import (
	"maps"
	"slices"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// Dish is a DISH socket.
type Dish struct {
	core.SocketBase

	//  Fair queueing object for inbound pipes.
	fq route.Fq

	//  Object for distributing the subscriptions upstream.
	dist route.Dist

	//  The repository of subscriptions.
	subscriptions map[string]struct{}

	//  If true, 'message' contains a matching message to return on the
	//  next recv call.
	hasMessage bool
	message    core.Msg
}

func NewDish(parent *core.Ctx, tid uint32, sid int) *Dish {
	d := &Dish{}
	d.CtorDish(parent, tid, sid)
	return d
}

func (d *Dish) CtorDish(parent *core.Ctx, tid uint32, sid int) {
	d.SocketBase.CtorSocketBase(parent, tid, sid, true)
	d.SetVirtualSocketBase(d)
	d.fq.CtorFq()
	d.dist.CtorDist()
	d.subscriptions = make(map[string]struct{})
	d.hasMessage = false

	d.Options.Type = base.ZMQ_DISH

	//  When socket is being closed down we don't want to wait till pending
	//  subscription commands are sent to the wire.
	d.Options.Linger.Store(0)

	rc := d.message.Init()
	base.ErrnoAssert(rc == 0, nil)
}

func (d *Dish) Delete() {
	err := d.message.Close()
	base.NoError(err)

	d.dist.Delete()
	d.fq.Delete()
	d.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (d *Dish) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)
	d.fq.Attach(pipe)
	d.dist.Attach(pipe)

	//  Send all the cached subscriptions to the new upstream peer.
	d.SendSubscriptions(pipe)
}

func (d *Dish) XreadActivated(pipe *core.Pipe) {
	d.fq.Activated(pipe)
}

func (d *Dish) XwriteActivated(pipe *core.Pipe) {
	d.dist.Activated(pipe)
}

func (d *Dish) XpipeTerminated(pipe *core.Pipe) {
	d.fq.PipeTerminated(pipe)
	d.dist.PipeTerminated(pipe)
}

func (d *Dish) Xhiccuped(pipe *core.Pipe) {
	//  Send all the cached subscriptions to the hiccuped pipe.
	d.SendSubscriptions(pipe)
}

func (d *Dish) Xjoin(group string) error {
	if len(group) > base.ZMQ_GROUP_MAX_LENGTH {
		return base.EINVAL
	}

	//  User cannot join same group twice
	if _, found := d.subscriptions[group]; found {
		return base.EINVAL
	}
	d.subscriptions[group] = struct{}{}

	var msg core.Msg
	rc := msg.InitJoin()
	base.ErrnoAssert(rc == 0, nil)

	err := msg.SetGroup(group)
	base.NoError(err)

	err = d.dist.SendToAll(&msg)
	errClose := msg.Close()
	base.NoError(errClose)
	return err
}

func (d *Dish) Xleave(group string) error {
	if len(group) > base.ZMQ_GROUP_MAX_LENGTH {
		return base.EINVAL
	}

	if _, found := d.subscriptions[group]; !found {
		return base.EINVAL
	}
	delete(d.subscriptions, group)

	var msg core.Msg
	rc := msg.InitLeave()
	base.ErrnoAssert(rc == 0, nil)

	err := msg.SetGroup(group)
	base.NoError(err)

	err = d.dist.SendToAll(&msg)
	errClose := msg.Close()
	base.NoError(errClose)
	return err
}

func (d *Dish) Xsend(msg *core.Msg) error {
	return base.ENOTSUP
}

func (d *Dish) XhasOut() bool {
	//  Subscription can be added/removed anytime.
	return true
}

func (d *Dish) Xrecv(msg *core.Msg) error {
	//  If there's already a message prepared by a previous call to zmq_poll,
	//  return it straight ahead.
	if d.hasMessage {
		err := msg.Move(&d.message)
		base.NoError(err)
		d.hasMessage = false
		return nil
	}

	return d.Xxrecv(msg)
}

func (d *Dish) Xxrecv(msg *core.Msg) error {
	for {
		//  Get a message using fair queueing algorithm.
		err := d.fq.Recv(msg)

		//  If there's no message available, return immediately.
		//  The same when error occurs.
		if err != nil {
			return err
		}

		//  Skip non matching messages
		if _, found := d.subscriptions[msg.Group()]; found {
			break
		}
	}

	//  Found a matching message
	return nil
}

func (d *Dish) XhasIn() bool {
	//  If there's already a message prepared by a previous call to zmq_poll,
	//  return straight ahead.
	if d.hasMessage {
		return true
	}

	err := d.Xxrecv(&d.message)
	if err != nil {
		base.ErrnoAssert(err == base.EAGAIN, err)
		return false
	}

	//  Matching message found
	d.hasMessage = true
	return true
}

// SendSubscriptions sends the subscriptions to a pipe.
func (d *Dish) SendSubscriptions(pipe *core.Pipe) {
	//  Send the subscriptions in key order.
	for _, it := range slices.Sorted(maps.Keys(d.subscriptions)) {
		var msg core.Msg
		rc := msg.InitJoin()
		base.ErrnoAssert(rc == 0, nil)

		err := msg.SetGroup(it)
		base.NoError(err)

		//  Send it to the pipe.
		pipe.Write(&msg)
	}

	pipe.Flush()
}

// dishSessionState is the state of a DishSession.
type dishSessionState int

const (
	DishSessionGroup dishSessionState = iota
	DishSessionBody
)

// DishSession is the session of a DISH socket.
type DishSession struct {
	core.SessionBase

	state dishSessionState

	groupMsg core.Msg
}

func NewDishSession(ioThread *core.IoThread, connect bool, socket *core.SocketBase, options *core.Options, addr *core.Address) *DishSession {
	ds := &DishSession{}
	ds.CtorDishSession(ioThread, connect, socket, options, addr)
	return ds
}

func (ds *DishSession) CtorDishSession(ioThread *core.IoThread, connect bool, socket *core.SocketBase, options *core.Options, addr *core.Address) {
	ds.SessionBase.CtorSessionBase(ioThread, connect, socket, options, addr)
	ds.SetVirtualSessionBase(ds)
	ds.state = DishSessionGroup
}

func (ds *DishSession) Delete() {
	ds.SessionBase.Delete()
}

//  Overrides of the functions from SessionBase.

func (ds *DishSession) PushMsg(msg *core.Msg) error {
	if ds.state == DishSessionGroup {
		if (msg.Flags() & core.MsgMore) != core.MsgMore {
			return base.EFAULT
		}

		if msg.Size() > base.ZMQ_GROUP_MAX_LENGTH {
			return base.EFAULT
		}

		ds.groupMsg = *msg
		ds.state = DishSessionBody

		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
		return nil
	}

	groupSetting := msg.Group()
	var err error
	//  group_setting[0] != 0
	if len(groupSetting) != 0 {
		goto hasGroup
	}

	//  Set the message group
	err = msg.SetGroupWithLength(ds.groupMsg.Data())
	base.NoError(err)

	//  We set the group, so we don't need the group_msg anymore
	err = ds.groupMsg.Close()
	base.NoError(err)
hasGroup:
	//  Thread safe socket doesn't support multipart messages
	if (msg.Flags() & core.MsgMore) == core.MsgMore {
		return base.EFAULT
	}

	//  Push message to dish socket
	err = ds.SessionBase.PushMsg(msg)

	if err == nil {
		ds.state = DishSessionGroup
	}

	return err
}

func (ds *DishSession) PullMsg(msg *core.Msg) error {
	err := ds.SessionBase.PullMsg(msg)

	if err != nil {
		return err
	}

	if !msg.IsJoin() && !msg.IsLeave() {
		return nil
	}

	groupLength := len(msg.Group())

	var command core.Msg
	var offset int

	if msg.IsJoin() {
		err = command.InitSize(groupLength + 5)
		base.NoError(err)
		offset = 5
		copy(command.Data(), "\x04JOIN")
	} else {
		err = command.InitSize(groupLength + 6)
		base.NoError(err)
		offset = 6
		copy(command.Data(), "\x05LEAVE")
	}

	command.SetFlags(core.MsgCommand)
	commandData := command.Data()

	//  Copy the group
	copy(commandData[offset:], msg.Group())

	//  Close the join message
	err = msg.Close()
	base.NoError(err)

	*msg = command

	return nil
}

func (ds *DishSession) Reset() {
	ds.SessionBase.Reset()
	ds.state = DishSessionGroup
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_DISH, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewDish(parent, tid, sid).SocketBase
	})
	core.RegisterSessionType(base.ZMQ_DISH, func(ioThread *core.IoThread, active bool, socket *core.SocketBase, options *core.Options, addr *core.Address) *core.SessionBase {
		return &NewDishSession(ioThread, active, socket, options, addr).SessionBase
	})
}
