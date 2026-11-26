package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// IoObjectHandle identifies a file descriptor registered with the poller.
type IoObjectHandle = PollerHandle

// IoObject is a simple base for objects that live in I/O threads. It makes
// communication with the poller object easier and makes defining unneeded
// event handlers unnecessary.
type IoObject struct {
	//  The most derived object, registered with the poller as the sink of
	//  the events.
	VPollEvents IPollEvents

	poller *Poller
}

func (io *IoObject) CtorIoObject(ioThread *IoThread) {
	io.poller = nil
	if ioThread != nil {
		io.Plug(ioThread)
	}
}

// SetVirtualIoObject records the most derived object.
func (io *IoObject) SetVirtualIoObject(v IPollEvents) {
	io.VPollEvents = v
}

func (io *IoObject) Delete() {
}

// Plug: when migrating an object from one I/O thread to another, first
// unplug it, then migrate it, then plug it to the new thread.
func (io *IoObject) Plug(ioThread *IoThread) {
	base.ZmqAssert(ioThread != nil)
	base.ZmqAssert(io.poller == nil)

	//  Retrieve the poller from the thread we are running in.
	io.poller = ioThread.Poller()
}

func (io *IoObject) Unplug() {
	base.ZmqAssert(io.poller != nil)

	//  Forget about old poller in preparation to be migrated
	//  to a different I/O thread.
	io.poller = nil
}

//  Methods to access underlying poller object.

func (io *IoObject) AddFd(fd base.Fd) IoObjectHandle {
	return io.poller.AddFd(fd, io.VPollEvents)
}

func (io *IoObject) RmFd(handle IoObjectHandle) {
	io.poller.RmFd(handle)
}

func (io *IoObject) SetPollin(handle IoObjectHandle) {
	io.poller.SetPollin(handle)
}

func (io *IoObject) ResetPollin(handle IoObjectHandle) {
	io.poller.ResetPollin(handle)
}

func (io *IoObject) SetPollout(handle IoObjectHandle) {
	io.poller.SetPollout(handle)
}

func (io *IoObject) ResetPollout(handle IoObjectHandle) {
	io.poller.ResetPollout(handle)
}

func (io *IoObject) AddTimer(timeout int, id int) {
	io.poller.AddTimer(timeout, io.VPollEvents, id)
}

func (io *IoObject) CancelTimer(id int) {
	io.poller.CancelTimer(io.VPollEvents, id)
}

//  IPollEvents interface implementation.

func (io *IoObject) InEvent() {
	base.ZmqAssert(false)
}

func (io *IoObject) OutEvent() {
	base.ZmqAssert(false)
}

func (io *IoObject) TimerEvent(id int) {
	base.ZmqAssert(false)
}
