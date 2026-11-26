package route

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// Lb manages a set of outbound pipes. On send
// it load balances messages fairly among the pipes.
type Lb struct {
	//  List of outbound pipes.
	pipes base.Array[core.Pipe]

	//  Number of active pipes. All the active pipes are located at the
	//  beginning of the pipes array.
	active int

	//  Points to the last pipe that the most recent message was sent to.
	current int

	//  True if last we are in the middle of a multipart message.
	more bool

	//  True if we are dropping current message.
	dropping bool
}

func (l *Lb) CtorLb() {
	l.pipes.CtorArray(core.PipeArrayItem2)
	l.active = 0
	l.current = 0
	l.more = false
	l.dropping = false
}

func (l *Lb) Delete() {
	base.ZmqAssert(l.pipes.Empty())
}

func (l *Lb) Attach(pipe *core.Pipe) {
	l.pipes.PushBack(pipe)
	l.Activated(pipe)
}

func (l *Lb) PipeTerminated(pipe *core.Pipe) {
	index := l.pipes.Index(pipe)

	//  If we are in the middle of multipart message and current pipe
	//  have disconnected, we have to drop the remainder of the message.
	if index == l.current && l.more {
		l.dropping = true
	}

	//  Remove the pipe from the list; adjust number of active pipes
	//  accordingly.
	if index < l.active {
		l.active--
		l.pipes.Swap(index, l.active)
		if l.current == l.active {
			l.current = 0
		}
	}
	l.pipes.Erase(pipe)
}

func (l *Lb) Activated(pipe *core.Pipe) {
	//  Move the pipe to the list of active pipes.
	l.pipes.Swap(l.pipes.Index(pipe), l.active)
	l.active++
}

func (l *Lb) Send(msg *core.Msg) error {
	return l.Sendpipe(msg, nil)
}

// Sendpipe sends a message and stores the pipe that was used in pipe.
// It is possible for this function to return success but keep pipe
// unset if the rest of a multipart message to a terminated pipe is
// being dropped. For the first frame, this will never happen.
func (l *Lb) Sendpipe(msg *core.Msg, pipe **core.Pipe) error {
	//  Drop the message if required. If we are at the end of the message
	//  switch back to non-dropping mode.
	if l.dropping {
		l.more = (msg.Flags() & core.MsgMore) != 0
		l.dropping = l.more

		err := msg.Close()
		base.NoError(err)
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
		return nil
	}

	for l.active > 0 {
		if l.pipes.At(l.current).Write(msg) {
			if pipe != nil {
				*pipe = l.pipes.At(l.current)
			}
			break
		}

		// If send fails for multi-part msg rollback other
		// parts sent earlier and return EAGAIN.
		// Application should handle this as suitable
		if l.more {
			l.pipes.At(l.current).Rollback()
			// At this point the pipe is already being deallocated
			// and the first N frames are unreachable (the outpipe is
			// most likely already nil so rollback won't actually do
			// anything and they can't be un-written to deliver later).
			// Return EFAULT to the SocketBase caller to drop current message
			// and any other subsequent frames to avoid them being
			// "stuck" and received when a new client reconnects, which
			// would break atomicity of multi-part messages (in blocking mode
			// SocketBase just tries again and again to send the same message)
			// Note that given dropping mode returns 0, the user will
			// never know that the message could not be delivered, but
			// can't really fix it without breaking backward compatibility.
			// -2/EAGAIN (core.EAGAINDROP here) will make sure socket_base
			// caller does not re-enter immediately or after a short sleep in
			// blocking mode.
			l.dropping = (msg.Flags() & core.MsgMore) != 0
			l.more = false
			return core.EAGAINDROP
		}

		l.active--
		if l.current < l.active {
			l.pipes.Swap(l.current, l.active)
		} else {
			l.current = 0
		}
	}

	//  If there are no pipes we cannot send the message.
	if l.active == 0 {
		return base.EAGAIN
	}

	//  If it's final part of the message we can flush it downstream and
	//  continue round-robining (load balance).
	l.more = (msg.Flags() & core.MsgMore) != 0
	if !l.more {
		l.pipes.At(l.current).Flush()

		l.current++
		if l.current >= l.active {
			l.current = 0
		}
	}

	//  Detach the message from the data buffer.
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)

	return nil
}

func (l *Lb) HasOut() bool {
	//  If one part of the message was already written we can definitely
	//  write the rest of the message.
	if l.more {
		return true
	}

	for l.active > 0 {
		//  Check whether a pipe has room for another message.
		if l.pipes.At(l.current).CheckWrite() {
			return true
		}

		//  Deactivate the pipe.
		l.active--
		l.pipes.Swap(l.current, l.active)
		if l.current == l.active {
			l.current = 0
		}
	}

	return false
}
