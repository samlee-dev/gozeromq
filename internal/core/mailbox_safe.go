package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// MailboxSafe is a thread-safe mailbox, shared by several receivers and
// senders, used by thread-safe sockets.
type MailboxSafe struct {
	//  The pipe to store actual commands.
	cpipe base.Ypipe[Command]

	//  Condition variable to pass signals from writer thread to reader thread.
	condVar base.ConditionVariable

	//  Synchronize access to the mailbox from receivers and senders
	sync *base.RecursiveMutex

	signalers []*base.Signaler
}

func NewMailboxSafe(sync *base.RecursiveMutex) *MailboxSafe {
	ms := &MailboxSafe{}
	ms.CtorMailboxSafe(sync)
	return ms
}

func (ms *MailboxSafe) CtorMailboxSafe(sync *base.RecursiveMutex) {
	ms.cpipe.CtorYpipe(base.CommandPipeGranularity)
	ms.condVar.CtorConditionVariable()
	ms.sync = sync

	//  Get the pipe into passive state. That way, if the users starts by
	//  polling on the associated file descriptor it will get woken up when
	//  new command is posted.
	ok := ms.cpipe.CheckRead()
	base.ZmqAssert(!ok)
}

func (ms *MailboxSafe) Delete() {
	//  TODO: Retrieve and deallocate commands inside the cpipe.

	// Work around problem that other threads might still be in our
	// send() method, by waiting on the mutex before disappearing.
	ms.sync.Lock()
	ms.sync.Unlock()
}

// AddSignaler adds signaler to mailbox which will be called when a message
// is ready.
func (ms *MailboxSafe) AddSignaler(signaler *base.Signaler) {
	ms.signalers = append(ms.signalers, signaler)
}

func (ms *MailboxSafe) RemoveSignaler(signaler *base.Signaler) {
	// TODO: make a copy of array and signal outside the lock
	end := len(ms.signalers)
	it := 0
	for ; it != end; it++ {
		if ms.signalers[it] == signaler {
			break
		}
	}
	if it != end {
		ms.signalers = append(ms.signalers[:it], ms.signalers[it+1:]...)
	}
}

func (ms *MailboxSafe) ClearSignalers() {
	ms.signalers = nil
}

func (ms *MailboxSafe) Send(cmd *Command) {
	ms.sync.Lock()
	ms.cpipe.Write(cmd, false)
	ok := ms.cpipe.Flush()

	if !ok {
		ms.condVar.Broadcast()

		for it, end := 0, len(ms.signalers); it != end; it++ {
			ms.signalers[it].Send()
		}
	}

	ms.sync.Unlock()
}

func (ms *MailboxSafe) Recv(cmd *Command, timeout int) error {
	//  Try to get the command straight away.
	if ms.cpipe.Read(cmd) {
		return nil
	}

	//  If the timeout is zero, it will be quicker to release the lock, giving other a chance to send a command
	//  and immediately relock it.
	if timeout == 0 {
		ms.sync.Unlock()
		ms.sync.Lock()
	} else {
		//  Wait for signal from the command sender.
		if err := ms.condVar.Wait(ms.sync, timeout); err != nil {
			base.ErrnoAssert(err == base.EAGAIN || err == base.EINTR, err)
			return err
		}
	}

	//  Another thread may already fetch the command
	ok := ms.cpipe.Read(cmd)

	if !ok {
		return base.EAGAIN
	}

	return nil
}
