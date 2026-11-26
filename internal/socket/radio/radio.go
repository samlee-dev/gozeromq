package radio

import (
	"bytes"
	"encoding/binary"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/socket/route"
)

// Radio is a RADIO socket.
type Radio struct {
	core.SocketBase

	//  List of all subscriptions mapped to corresponding pipes. The pipes
	//  of a key are kept in insertion order.
	subscriptions map[string][]*core.Pipe

	//  List of udp pipes
	udpPipes []*core.Pipe

	//  Distributor of messages holding the list of outbound pipes.
	dist route.Dist

	//  Drop messages if HWM reached, otherwise return with EAGAIN
	lossy bool
}

func NewRadio(parent *core.Ctx, tid uint32, sid int) *Radio {
	r := &Radio{}
	r.CtorRadio(parent, tid, sid)
	return r
}

func (r *Radio) CtorRadio(parent *core.Ctx, tid uint32, sid int) {
	r.SocketBase.CtorSocketBase(parent, tid, sid, true)
	r.SetVirtualSocketBase(r)
	r.subscriptions = make(map[string][]*core.Pipe)
	r.udpPipes = nil
	r.dist.CtorDist()
	r.lossy = true

	r.Options.Type = base.ZMQ_RADIO
}

func (r *Radio) Delete() {
	r.dist.Delete()
	r.SocketBase.Delete()
}

//  Overrides of functions from SocketBase.

func (r *Radio) XattachPipe(pipe *core.Pipe, subscribeToAll bool, locallyInitiated bool) {
	base.ZmqAssert(pipe != nil)

	//  Don't delay pipe termination as there is no one
	//  to receive the delimiter.
	pipe.SetNodelay()

	r.dist.Attach(pipe)

	if subscribeToAll {
		r.udpPipes = append(r.udpPipes, pipe)
	} else {
		//  The pipe is active when attached. Let's read the subscriptions from
		//  it, if any.
		r.XreadActivated(pipe)
	}
}

func (r *Radio) XreadActivated(pipe *core.Pipe) {
	//  There are some subscriptions waiting. Let's process them.
	var msg core.Msg
	for pipe.Read(&msg) {
		//  Apply the subscription to the trie
		if msg.IsJoin() || msg.IsLeave() {
			group := msg.Group()

			if msg.IsJoin() {
				r.subscriptions[group] = append(r.subscriptions[group], pipe)
			} else {
				range_ := r.subscriptions[group]

				for it := 0; it != len(range_); it++ {
					if range_[it] == pipe {
						range_ = append(range_[:it], range_[it+1:]...)
						if len(range_) == 0 {
							delete(r.subscriptions, group)
						} else {
							r.subscriptions[group] = range_
						}
						break
					}
				}
			}
		}
		msg.Close()
	}
}

func (r *Radio) XwriteActivated(pipe *core.Pipe) {
	r.dist.Activated(pipe)
}

func (r *Radio) Xsetsockopt(option int, optval []byte) error {
	//  4 is the size of an int option value.
	if len(optval) != 4 || int(int32(binary.NativeEndian.Uint32(optval))) < 0 {
		return base.EINVAL
	}
	if option == base.ZMQ_XPUB_NODROP {
		r.lossy = (int(int32(binary.NativeEndian.Uint32(optval))) == 0)
	} else {
		return base.EINVAL
	}
	return nil
}

func (r *Radio) XpipeTerminated(pipe *core.Pipe) {
	//  The map is walked key by key; the entries of the pipe are erased
	//  from each of them.
	for first, range_ := range r.subscriptions {
		for it := 0; it != len(range_); {
			if range_[it] == pipe {
				range_ = append(range_[:it], range_[it+1:]...)
			} else {
				it++
			}
		}
		if len(range_) == 0 {
			delete(r.subscriptions, first)
		} else {
			r.subscriptions[first] = range_
		}
	}

	{
		end := len(r.udpPipes)
		it := 0
		for it != end && r.udpPipes[it] != pipe {
			it++
		}
		if it != end {
			r.udpPipes = append(r.udpPipes[:it], r.udpPipes[it+1:]...)
		}
	}

	r.dist.PipeTerminated(pipe)
}

func (r *Radio) Xsend(msg *core.Msg) error {
	//  Radio sockets do not allow multipart data (ZMQ_SNDMORE)
	if (msg.Flags() & core.MsgMore) != 0 {
		return base.EINVAL
	}

	r.dist.Unmatch()

	range_ := r.subscriptions[msg.Group()]

	for it := 0; it != len(range_); it++ {
		r.dist.Match(range_[it])
	}

	for it, end := 0, len(r.udpPipes); it != end; it++ {
		r.dist.Match(r.udpPipes[it])
	}

	if r.lossy || r.dist.CheckHwm() {
		//  Yay, sent successfully (send_to_matching always succeeds)
		return r.dist.SendToMatching(msg)
	}

	return base.EAGAIN
}

func (r *Radio) XhasOut() bool {
	return route.DistHasOut()
}

func (r *Radio) Xrecv(msg *core.Msg) error {
	//  Messages cannot be received from PUB socket.
	return base.ENOTSUP
}

func (r *Radio) XhasIn() bool {
	return false
}

// radioSessionState is the state of a RadioSession.
type radioSessionState int

const (
	RadioSessionGroup radioSessionState = iota
	RadioSessionBody
)

// RadioSession is the session of a RADIO socket.
type RadioSession struct {
	core.SessionBase

	state radioSessionState

	pendingMsg core.Msg
}

func NewRadioSession(ioThread *core.IoThread, connect bool, socket *core.SocketBase, options *core.Options, addr *core.Address) *RadioSession {
	rs := &RadioSession{}
	rs.CtorRadioSession(ioThread, connect, socket, options, addr)
	return rs
}

func (rs *RadioSession) CtorRadioSession(ioThread *core.IoThread, connect bool, socket *core.SocketBase, options *core.Options, addr *core.Address) {
	rs.SessionBase.CtorSessionBase(ioThread, connect, socket, options, addr)
	rs.SetVirtualSessionBase(rs)
	rs.state = RadioSessionGroup
}

func (rs *RadioSession) Delete() {
	rs.SessionBase.Delete()
}

//  Overrides of the functions from SessionBase.

func (rs *RadioSession) PushMsg(msg *core.Msg) error {
	if (msg.Flags() & core.MsgCommand) != 0 {
		commandData := msg.Data()
		dataSize := msg.Size()

		//  (group, group_length)
		var group []byte
		var joinLeaveMsg core.Msg
		var rc int

		//  Set the msg type to either JOIN or LEAVE
		if dataSize >= 5 && bytes.Equal(commandData[:5], []byte("\x04JOIN")) {
			group = commandData[5:dataSize]
			rc = joinLeaveMsg.InitJoin()
		} else if dataSize >= 6 && bytes.Equal(commandData[:6], []byte("\x05LEAVE")) {
			group = commandData[6:dataSize]
			rc = joinLeaveMsg.InitLeave()
		} else {
			//  If it is not a JOIN or LEAVE just push the message
			return rs.SessionBase.PushMsg(msg)
		}

		base.ErrnoAssert(rc == 0, nil)

		//  Set the group
		err := joinLeaveMsg.SetGroupWithLength(group)
		base.NoError(err)

		//  Close the current command
		err = msg.Close()
		base.NoError(err)

		//  Push the join or leave command
		*msg = joinLeaveMsg
		return rs.SessionBase.PushMsg(msg)
	}
	return rs.SessionBase.PushMsg(msg)
}

func (rs *RadioSession) PullMsg(msg *core.Msg) error {
	if rs.state == RadioSessionGroup {
		if err := rs.SessionBase.PullMsg(&rs.pendingMsg); err != nil {
			return err
		}

		group := rs.pendingMsg.Group()
		length := len(group)

		//  First frame is the group
		err := msg.InitSize(length)
		base.NoError(err)
		msg.SetFlags(core.MsgMore)
		copy(msg.Data(), group)

		//  Next status is the body
		rs.state = RadioSessionBody
		return nil
	}
	*msg = rs.pendingMsg
	rs.state = RadioSessionGroup
	return nil
}

func (rs *RadioSession) Reset() {
	rs.SessionBase.Reset()
	rs.state = RadioSessionGroup
}

// init registers the socket type with core.RegisterSocketType.
func init() {
	core.RegisterSocketType(base.ZMQ_RADIO, func(parent *core.Ctx, tid uint32, sid int) *core.SocketBase {
		return &NewRadio(parent, tid, sid).SocketBase
	})
	core.RegisterSessionType(base.ZMQ_RADIO, func(ioThread *core.IoThread, active bool, socket *core.SocketBase, options *core.Options, addr *core.Address) *core.SessionBase {
		return &NewRadioSession(ioThread, active, socket, options, addr).SessionBase
	})
}
