package route

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// Fq manages a set of inbound pipes. On receive it
// performs fair queueing so that senders gone berserk won't cause denial of
// service for decent senders.
type Fq struct {
	//  Inbound pipes.
	pipes base.Array[core.Pipe]

	//  Number of active pipes. All the active pipes are located at the
	//  beginning of the pipes array.
	active int

	//  Index of the next bound pipe to read a message from.
	current int

	//  If true, part of a multipart message was already received, but
	//  there are following parts still waiting in the current pipe.
	more bool
}

func (f *Fq) CtorFq() {
	f.pipes.CtorArray(core.PipeArrayItem1)
	f.active = 0
	f.current = 0
	f.more = false
}

func (f *Fq) Delete() {
	base.ZmqAssert(f.pipes.Empty())
}

func (f *Fq) Attach(pipe *core.Pipe) {
	f.pipes.PushBack(pipe)
	f.pipes.Swap(f.active, f.pipes.Size()-1)
	f.active++
}

func (f *Fq) PipeTerminated(pipe *core.Pipe) {
	index := f.pipes.Index(pipe)

	//  Remove the pipe from the list; adjust number of active pipes
	//  accordingly.
	if index < f.active {
		f.active--
		f.pipes.Swap(index, f.active)
		if f.current == f.active {
			f.current = 0
		}
	}
	f.pipes.Erase(pipe)
}

func (f *Fq) Activated(pipe *core.Pipe) {
	//  Move the pipe to the list of active pipes.
	f.pipes.Swap(f.pipes.Index(pipe), f.active)
	f.active++
}

func (f *Fq) Recv(msg *core.Msg) error {
	return f.Recvpipe(msg, nil)
}

func (f *Fq) Recvpipe(msg *core.Msg, pipe **core.Pipe) error {
	//  Deallocate old content of the message.
	err := msg.Close()
	base.NoError(err)

	//  Round-robin over the pipes to get the next message.
	for f.active > 0 {
		//  Try to fetch new message. If we've already read part of the message
		//  subsequent part should be immediately available.
		fetched := f.pipes.At(f.current).Read(msg)

		//  Note that when message is not fetched, current pipe is deactivated
		//  and replaced by another active pipe. Thus we don't have to increase
		//  the 'current' pointer.
		if fetched {
			if pipe != nil {
				*pipe = f.pipes.At(f.current)
			}
			f.more = (msg.Flags() & core.MsgMore) != 0
			if !f.more {
				f.current = (f.current + 1) % f.active
			}
			return nil
		}

		//  Check the atomicity of the message.
		//  If we've already received the first part of the message
		//  we should get the remaining parts without blocking.
		base.ZmqAssert(!f.more)

		f.active--
		f.pipes.Swap(f.current, f.active)
		if f.current == f.active {
			f.current = 0
		}
	}

	//  No message is available. Initialise the output parameter
	//  to be a 0-byte message.
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)
	return base.EAGAIN
}

func (f *Fq) HasIn() bool {
	//  There are subsequent parts of the partly-read message available.
	if f.more {
		return true
	}

	//  Note that messing with current doesn't break the fairness of fair
	//  queueing algorithm. If there are no messages available current will
	//  get back to its original value. Otherwise it'll point to the first
	//  pipe holding messages, skipping only pipes with no messages available.
	for f.active > 0 {
		if f.pipes.At(f.current).CheckRead() {
			return true
		}

		//  Deactivate the pipe.
		f.active--
		f.pipes.Swap(f.current, f.active)
		if f.current == f.active {
			f.current = 0
		}
	}

	return false
}
