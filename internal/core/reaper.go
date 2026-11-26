package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// Reaper is the thread that tears down closed sockets.
type Reaper struct {
	Object

	//  Reaper thread accesses incoming commands via this mailbox.
	mailbox Mailbox

	//  Handle associated with mailbox' file descriptor.
	mailboxHandle PollerHandle

	//  I/O multiplexing is performed using a poller object.
	poller *Poller

	//  Number of sockets being reaped at the moment.
	sockets int

	//  If true, we were already asked to terminate.
	terminating bool
}

func NewReaper(ctx *Ctx, tid uint32) *Reaper {
	r := &Reaper{}
	r.CtorReaper(ctx, tid)
	return r
}

func (r *Reaper) CtorReaper(ctx *Ctx, tid uint32) {
	r.Object.CtorObject(ctx, tid)
	r.SetVirtualObject(r)
	r.mailbox.CtorMailbox()
	r.mailboxHandle = nil
	r.poller = nil
	r.sockets = 0
	r.terminating = false

	if !r.mailbox.Valid() {
		return
	}

	r.poller = NewPoller(&ctx.ThreadCtx)

	if r.mailbox.Fd() != base.RetiredFd {
		r.mailboxHandle = r.poller.AddFd(r.mailbox.Fd(), r)
		r.poller.SetPollin(r.mailboxHandle)
	}
}

func (r *Reaper) Delete() {
	if r.poller != nil {
		r.poller.Delete()
		r.poller = nil
	}
	r.mailbox.Delete()
	r.Object.Delete()
}

func (r *Reaper) Mailbox() *Mailbox {
	return &r.mailbox
}

func (r *Reaper) Start() {
	base.ZmqAssert(r.mailbox.Valid())

	//  Start the thread.
	r.poller.Start("Reaper")
}

func (r *Reaper) Stop() {
	if r.Mailbox().Valid() {
		r.SendStop()
	}
}

//  IPollEvents implementation.

func (r *Reaper) InEvent() {
	for {
		//  Get the next command. If there is none, exit.
		var cmd Command
		err := r.mailbox.Recv(&cmd, 0)
		if err == base.EINTR {
			continue
		}
		if err == base.EAGAIN {
			break
		}
		base.NoError(err)

		//  Process the command.
		cmd.destination.ProcessCommand(&cmd)
	}
}

func (r *Reaper) OutEvent() {
	base.ZmqAssert(false)
}

func (r *Reaper) TimerEvent(id int) {
	base.ZmqAssert(false)
}

//  Command handlers.

func (r *Reaper) ProcessStop() {
	r.terminating = true

	//  If there are no sockets being reaped finish immediately.
	if r.sockets == 0 {
		r.SendDone()
		r.poller.RmFd(r.mailboxHandle)
		r.poller.Stop()
	}
}

func (r *Reaper) ProcessReap(socket *SocketBase) {
	//  Add the socket to the poller.
	socket.StartReaping(r.poller)

	r.sockets++
}

func (r *Reaper) ProcessReaped() {
	r.sockets--

	//  If reaped was already asked to terminate and there are no more sockets,
	//  finish immediately.
	if r.sockets == 0 && r.terminating {
		r.SendDone()
		r.poller.RmFd(r.mailboxHandle)
		r.poller.Stop()
	}
}
