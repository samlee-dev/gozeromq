//go:build linux && !gozmq_portable

package core

import (
	"time"

	"github.com/samlee-dev/gozeromq/internal/base"

	"golang.org/x/sys/unix"
)

// EpollPollEntry is a file descriptor registered with Epoll.
type EpollPollEntry struct {
	fd     base.Fd
	ev     unix.EpollEvent
	events IPollEvents
}

// EpollHandle identifies a file descriptor registered with Epoll.
type EpollHandle = *EpollPollEntry

// Epoll implements socket polling mechanism using the Linux-specific epoll
// mechanism.
type Epoll struct {
	WorkerPollerBase

	//  Main epoll file descriptor
	epollFd base.Fd

	//  List of retired event sources.
	retired []*EpollPollEntry

	//  A Go pointer cannot be handed to the kernel, so epoll_event.data holds
	//  a key into this table.
	entries map[uint64]*EpollPollEntry
	lastKey uint64
}

func NewEpoll(ctx *ThreadCtx) *Epoll {
	e := &Epoll{}
	e.CtorEpoll(ctx)
	return e
}

func (e *Epoll) CtorEpoll(ctx *ThreadCtx) {
	e.WorkerPollerBase.CtorWorkerPollerBase(ctx)
	e.vWorkerPollerBase = e
	e.entries = make(map[uint64]*EpollPollEntry)

	var err error
	e.epollFd, err = unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	base.NoError(err)
}

func (e *Epoll) Delete() {
	//  Wait till the worker thread exits.
	e.StopWorker()

	unix.Close(e.epollFd)
	e.retired = nil
	e.entries = nil

	e.WorkerPollerBase.Delete()
}

func epollKey(ev *unix.EpollEvent) uint64 {
	return uint64(uint32(ev.Fd)) | uint64(uint32(ev.Pad))<<32
}

func (e *Epoll) AddFd(fd base.Fd, events IPollEvents) EpollHandle {
	e.CheckThread()
	pe := &EpollPollEntry{}

	pe.fd = fd
	pe.ev.Events = 0
	e.lastKey++
	pe.ev.Fd = int32(uint32(e.lastKey))
	pe.ev.Pad = int32(uint32(e.lastKey >> 32))
	e.entries[e.lastKey] = pe
	pe.events = events

	err := unix.EpollCtl(e.epollFd, unix.EPOLL_CTL_ADD, fd, &pe.ev)
	base.NoError(err)

	//  Increase the load metric of the thread.
	e.AdjustLoad(1)

	return pe
}

func (e *Epoll) RmFd(handle EpollHandle) {
	e.CheckThread()
	pe := handle
	err := unix.EpollCtl(e.epollFd, unix.EPOLL_CTL_DEL, pe.fd, &pe.ev)
	base.NoError(err)
	pe.fd = base.RetiredFd
	e.retired = append(e.retired, pe)

	//  Decrease the load metric of the thread.
	e.AdjustLoad(-1)
}

func (e *Epoll) SetPollin(handle EpollHandle) {
	e.CheckThread()
	pe := handle
	pe.ev.Events |= unix.EPOLLIN
	err := unix.EpollCtl(e.epollFd, unix.EPOLL_CTL_MOD, pe.fd, &pe.ev)
	base.NoError(err)
}

func (e *Epoll) ResetPollin(handle EpollHandle) {
	e.CheckThread()
	pe := handle
	pe.ev.Events &^= unix.EPOLLIN
	err := unix.EpollCtl(e.epollFd, unix.EPOLL_CTL_MOD, pe.fd, &pe.ev)
	base.NoError(err)
}

func (e *Epoll) SetPollout(handle EpollHandle) {
	e.CheckThread()
	pe := handle
	pe.ev.Events |= unix.EPOLLOUT
	err := unix.EpollCtl(e.epollFd, unix.EPOLL_CTL_MOD, pe.fd, &pe.ev)
	base.NoError(err)
}

func (e *Epoll) ResetPollout(handle EpollHandle) {
	e.CheckThread()
	pe := handle
	pe.ev.Events &^= unix.EPOLLOUT
	err := unix.EpollCtl(e.epollFd, unix.EPOLL_CTL_MOD, pe.fd, &pe.ev)
	base.NoError(err)
}

func (e *Epoll) Stop() {
	e.CheckThread()
}

func EpollMaxFds() int {
	return -1
}

// Loop is the main event loop.
func (e *Epoll) Loop() {
	var evBuf [base.MaxIoEvents]unix.EpollEvent
	var y waitYield
	y.init(func(timeout int) (int, error) {
		return unix.EpollWait(e.epollFd, evBuf[:], timeout)
	})

	for {
		//  Execute any due timers.
		timeout := int(e.ExecuteTimers())

		if e.Load() == 0 {
			if timeout == 0 {
				break
			}

			//  No fd left (the mailbox is gone: the thread is stopping) but
			//  timers are pending. Only this goroutine adds timers, so nothing
			//  can come before the next one is due: sleep until then.
			time.Sleep(time.Duration(timeout) * time.Millisecond)
			continue
		}

		//  Wait for events.
		if timeout == 0 {
			timeout = -1
		}
		n, err := y.waitEvents(timeout)
		if err != nil {
			base.ErrnoAssert(err == base.EINTR, err)
			continue
		}

		for i := 0; i < n; i++ {
			pe := e.entries[epollKey(&evBuf[i])]

			if pe == nil {
				continue
			}
			if pe.events == nil {
				continue
			}
			if pe.fd == base.RetiredFd {
				continue
			}
			if evBuf[i].Events&(unix.EPOLLERR|unix.EPOLLHUP) != 0 {
				pe.events.InEvent()
			}
			if pe.fd == base.RetiredFd {
				continue
			}
			if evBuf[i].Events&unix.EPOLLOUT != 0 {
				pe.events.OutEvent()
			}
			if pe.fd == base.RetiredFd {
				continue
			}
			if evBuf[i].Events&unix.EPOLLIN != 0 {
				pe.events.InEvent()
			}
		}

		//  Destroy retired event sources.
		for _, pe := range e.retired {
			delete(e.entries, epollKey(&pe.ev))
		}
		e.retired = e.retired[:0]
	}
}
