package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// Mailbox is the command queue of a thread: one receiver, any number of
// senders, signalled through a file descriptor.
type Mailbox struct {
	//  The pipe to store actual commands.
	cpipe base.Ypipe[Command]

	//  Signaler to pass signals from writer thread to reader thread.
	signaler base.Signaler

	//  There's only one thread receiving from the mailbox, but there
	//  is arbitrary number of threads sending. Given that ypipe requires
	//  synchronised access on both of its endpoints, we have to synchronise
	//  the sending side.
	sync base.Mutex

	//  True if the underlying pipe is active, ie. when we are allowed to
	//  read commands from it.
	active bool
}

func NewMailbox() *Mailbox {
	m := &Mailbox{}
	m.CtorMailbox()
	return m
}

func (m *Mailbox) CtorMailbox() {
	m.cpipe.CtorYpipe(base.CommandPipeGranularity)
	m.signaler.CtorSignaler()

	//  Get the pipe into passive state. That way, if the users starts by
	//  polling on the associated file descriptor it will get woken up when
	//  new command is posted.
	ok := m.cpipe.CheckRead()
	base.ZmqAssert(!ok)
	m.active = false
}

func (m *Mailbox) Delete() {
	//  TODO: Retrieve and deallocate commands inside the cpipe.

	// Work around problem that other threads might still be in our
	// send() method, by waiting on the mutex before disappearing.
	m.sync.Lock()
	m.sync.Unlock()

	m.signaler.Delete()
}

func (m *Mailbox) Fd() base.Fd {
	return m.signaler.Fd()
}

func (m *Mailbox) Send(cmd *Command) {
	m.sync.Lock()
	m.cpipe.Write(cmd, false)
	ok := m.cpipe.Flush()
	m.sync.Unlock()
	if !ok {
		m.signaler.Send()
	}
}

func (m *Mailbox) Recv(cmd *Command, timeout int) error {
	//  Try to get the command straight away.
	if m.active {
		if m.cpipe.Read(cmd) {
			return nil
		}

		//  If there are no more commands available, switch into passive state.
		m.active = false
	}

	//  Wait for signal from the command sender.
	if err := m.signaler.Wait(timeout); err != nil {
		base.ErrnoAssert(err == base.EAGAIN || err == base.EINTR, err)
		return err
	}

	//  Receive the signal.
	if err := m.signaler.RecvFailable(); err != nil {
		base.ErrnoAssert(err == base.EAGAIN, err)
		return err
	}

	//  Switch into active state.
	m.active = true

	//  Get a command.
	ok := m.cpipe.Read(cmd)
	base.ZmqAssert(ok)
	return nil
}

func (m *Mailbox) Valid() bool {
	return m.signaler.Valid()
}
