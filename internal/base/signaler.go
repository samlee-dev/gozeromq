package base

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/samlee-dev/gozeromq/internal/sys"
)

// Signaler passes "wake up" signals from writer goroutines to the one reader
// of a mailbox. Signals are counted, like an eventfd counter.
//
// A signaler starts without a file descriptor. Signals are
// counted under a mutex and a waiting reader parks on a channel, so that the
// common path (inproc pipes, socket commands, blocking send and recv) makes no
// system call and a blocked reader holds no OS thread. The first call to
// Fd creates the descriptors, moves the pending signals into them, and from
// then on signals go through them: that is needed only where an fd
// is polled together with others (I/O thread and reaper pollers, ZMQ_FD,
// zmq_poll, the socket poller).
//
// The descriptors are made by makeFdpair, which has two flavors: an
// eventfd on Linux (signaler_eventfd.go; the
// reader and the writer are the same descriptor, a counter), and elsewhere
// a pair of connected sockets carrying one byte per signal
// (signaler_fdpair.go: socketpair () on Unix, a loopback TCP connection on
// Windows). Building with the tag gozmq_portable selects the second one on
// Linux too.
type Signaler struct {
	mu sync.Mutex

	//  Go mode (fd == RetiredFd): number of signals sent and not received.
	count uint64
	//  Holds a token when a reader may have to wake up. Buffered (1): a
	//  sender never blocks; a stale token only causes a spurious wake-up.
	wake chan struct{}
	//  The reader is parked in Wait (or about to be).
	parked bool

	//  Fd mode: the descriptor polled and read (r) and the one written (w),
	//  RetiredFd until Fd is first called. They are the same eventfd in the
	//  eventfd flavor.
	fd Fd
	w  Fd
	//  The descriptors could not be created (e.g. EMFILE).
	failed bool
}

// Wakeups counts the signals that woke a reader parked in Wait. The I/O
// threads' epoll loop reads it to decide whether to yield its P before
// blocking (see Epoll.Loop).
var Wakeups atomic.Uint64

func (s *Signaler) CtorSignaler() {
	s.wake = make(chan struct{}, 1)
	s.fd = RetiredFd
	s.w = RetiredFd
}

// Delete closes the descriptors, if any.
func (s *Signaler) Delete() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fd == RetiredFd {
		return
	}
	closeFdpair(s.fd, s.w)
	s.fd = RetiredFd
	s.w = RetiredFd
}

// Fd returns the file descriptor to be polled, creating the descriptors on
// the first call; RetiredFd if they could not be created. Once there is an
// fd, signals go through it.
func (s *Signaler) Fd() Fd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fd != RetiredFd || s.failed {
		return s.fd
	}
	r, w, err := makeFdpair()
	if err != nil {
		ErrnoAssert(err == ENFILE || err == EMFILE || err == ENOBUFS, err)
		s.failed = true
		return RetiredFd
	}
	s.fd = r
	s.w = w
	if s.count > 0 {
		s.writeFd(s.count)
		s.count = 0
	}
	//  A reader parked in Wait must switch to polling the fd.
	s.notify()
	return s.fd
}

func (s *Signaler) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Signaler) Send() {
	s.mu.Lock()
	if s.fd != RetiredFd {
		s.writeFd(1)
		s.mu.Unlock()
		return
	}
	s.count++
	woke := s.parked
	s.parked = false
	s.mu.Unlock()
	s.notify()
	if woke {
		Wakeups.Add(1)
	}
}

// Wait waits until a signal can be received: timeout in milliseconds, -1
// for no limit. It fails with EAGAIN when the time is up.
func (s *Signaler) Wait(timeout int) error {
	var timer *time.Timer
	var end uint64
	if timeout > 0 {
		end = ClockNowUs() + uint64(timeout)*1000
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		s.mu.Lock()
		fd, ready := s.fd, s.count > 0
		s.parked = !ready && fd == RetiredFd && timeout != 0
		s.mu.Unlock()
		if ready {
			return nil
		}
		if fd != RetiredFd {
			if timeout > 0 {
				//  Keep the original deadline; round up, never return early.
				now := ClockNowUs()
				timeout = 0
				if now < end {
					timeout = int((end - now + 999) / 1000)
				}
			}
			return s.waitFd(fd, timeout)
		}
		switch {
		case timeout == 0:
			return EAGAIN
		case timeout < 0:
			<-s.wake
		default:
			if timer == nil {
				timer = time.NewTimer(time.Duration(timeout) * time.Millisecond)
			}
			select {
			case <-s.wake:
			case <-timer.C:
				//  Time is up: one last look, in case a signal raced with
				//  the timer, then fail.
				timeout = 0
			}
		}
	}
}

func (s *Signaler) waitFd(fd Fd, timeout int) error {
	pfd := []sys.PollFd{{Fd: sys.PollFdFd(fd), Events: sys.POLLIN}}
	rc, err := PollRetryingEINTR(pfd, timeout)
	if rc < 0 {
		ErrnoAssert(err == EINTR, err)
		return EINTR
	}
	if rc == 0 {
		return EAGAIN
	}
	ZmqAssert(rc == 1)
	ZmqAssert(pfd[0].Revents&sys.POLLIN != 0)
	return nil
}

// Recv receives a signal, which must be there.
func (s *Signaler) Recv() {
	ZmqAssert(s.RecvFailable() == nil)
}

// RecvFailable receives a signal; fails with EAGAIN if there is none.
func (s *Signaler) RecvFailable() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fd == RetiredFd {
		if s.count == 0 {
			return EAGAIN
		}
		s.count--
		return nil
	}

	//  Attempt to read a signal.
	return s.readFd()
}

// Valid is false when the descriptors could not be created.
func (s *Signaler) Valid() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.failed
}

// UnblockSocket sets the socket into non-blocking mode.
func UnblockSocket(s Fd) {
	err := sys.SetNonblock(s, true)
	NoError(err)
}

// pollRetryingEINTR is poll () that does not return EINTR.
//
// In a Go process the runtime itself sends signals to
// its threads (to preempt goroutines), so EINTR happens spuriously, at any
// time; like the Go standard library, the call is restarted with the time
// that remains.
func PollRetryingEINTR(fds []sys.PollFd, timeout int) (int, error) {
	if timeout <= 0 {
		for {
			rc, err := sys.Poll(fds, timeout)
			if err != EINTR {
				return rc, err
			}
		}
	}
	end := ClockNowUs() + uint64(timeout)*1000
	for {
		rc, err := sys.Poll(fds, timeout)
		if err != EINTR {
			return rc, err
		}
		now := ClockNowUs()
		if now >= end {
			return 0, nil
		}
		//  Round up, so that the call never returns early.
		timeout = int((end - now + 999) / 1000)
	}
}
