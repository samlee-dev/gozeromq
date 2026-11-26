package core

import (
	"fmt"

	"github.com/samlee-dev/gozeromq/internal/base"
)

// IoThread is the generic part of the I/O thread. Polling-mechanism-specific
// features are implemented in separate "polling objects".
type IoThread struct {
	Object

	//  I/O thread accesses incoming commands via this mailbox.
	mailbox Mailbox

	//  Handle associated with mailbox' file descriptor.
	mailboxHandle PollerHandle

	//  I/O multiplexing is performed using a poller object.
	poller *Poller
}

func NewIoThread(ctx *Ctx, tid uint32) *IoThread {
	it := &IoThread{}
	it.CtorIoThread(ctx, tid)
	return it
}

func (it *IoThread) CtorIoThread(ctx *Ctx, tid uint32) {
	it.Object.CtorObject(ctx, tid)
	it.SetVirtualObject(it)
	it.mailbox.CtorMailbox()
	it.mailboxHandle = nil

	it.poller = NewPoller(&ctx.ThreadCtx)

	if it.mailbox.Fd() != base.RetiredFd {
		it.mailboxHandle = it.poller.AddFd(it.mailbox.Fd(), it)
		it.poller.SetPollin(it.mailboxHandle)
	}
}

// Delete cleans up. If the thread was started, it's necessary to call 'stop'
// first and wait till it terminates.
func (it *IoThread) Delete() {
	it.poller.Delete()
	it.poller = nil
	it.mailbox.Delete()
	it.Object.Delete()
}

// Start launches the physical thread.
func (it *IoThread) Start() {
	name := fmt.Sprintf("IO/%d", it.Tid()-CtxReaperTid-1)
	//  Start the underlying I/O thread.
	it.poller.Start(name)
}

// Stop asks underlying thread to stop.
func (it *IoThread) Stop() {
	it.SendStop()
}

// Mailbox returns mailbox associated with this I/O thread.
func (it *IoThread) Mailbox() *Mailbox {
	return &it.mailbox
}

// Load returns load experienced by the I/O thread.
func (it *IoThread) Load() int {
	return it.poller.Load()
}

//  IPollEvents implementation.

func (it *IoThread) InEvent() {
	//  TODO: Do we want to limit number of commands I/O thread can
	//  process in a single go?

	var cmd Command
	err := it.mailbox.Recv(&cmd, 0)

	for err == nil || err == base.EINTR {
		if err == nil {
			cmd.destination.ProcessCommand(&cmd)
		}
		err = it.mailbox.Recv(&cmd, 0)
	}

	base.ErrnoAssert(err == base.EAGAIN, err)
}

func (it *IoThread) OutEvent() {
	//  We are never polling for POLLOUT here. This function is never called.
	base.ZmqAssert(false)
}

func (it *IoThread) TimerEvent(id int) {
	//  No timers here. This function is never called.
	base.ZmqAssert(false)
}

// Poller is used by IoObjects to retrieve the associated poller object.
func (it *IoThread) Poller() *Poller {
	base.ZmqAssert(it.poller != nil)
	return it.poller
}

//  Command handlers.

func (it *IoThread) ProcessStop() {
	base.ZmqAssert(it.mailboxHandle != nil)
	it.poller.RmFd(it.mailboxHandle)
	it.poller.Stop()
}
