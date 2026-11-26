package sys

import (
	"syscall"
	"time"
	"unsafe"
)

// PollFd is a struct pollfd. Windows has WSAPoll, but it does not report
// a failed connect on all versions of Windows 10: Poll is made of
// select ().
type PollFd struct {
	Fd      Fd
	Events  int16
	Revents int16
}

// PollFdFd is the type of PollFd.Fd: PollFd{Fd: PollFdFd (fd)}.
type PollFdFd = Fd

// Events of Poll. They are the values of Linux: Poll is not WSAPoll.
const (
	POLLIN   = 0x1
	POLLPRI  = 0x2
	POLLOUT  = 0x4
	POLLERR  = 0x8
	POLLHUP  = 0x10
	POLLNVAL = 0x20
)

// Poll is poll () made of select (): timeout in milliseconds, -1 for no
// limit. A descriptor is readable (POLLIN), writable (POLLOUT), or in the
// exception set, which is out-of-band data (POLLPRI when it is asked for)
// or a failed connect (POLLERR). A descriptor that is not a socket makes
// the call fail with ENOTSOCK, where poll () would report POLLNVAL.
func Poll(fds []PollFd, timeout int) (int, error) {
	var r, w, e FdSet
	for i := range fds {
		fds[i].Revents = 0
		if fds[i].Events&POLLIN != 0 {
			r.Set(fds[i].Fd)
		}
		if fds[i].Events&POLLOUT != 0 {
			w.Set(fds[i].Fd)
		}
		e.Set(fds[i].Fd)
	}
	if len(fds) == 0 {
		return 0, sleep(timeout)
	}
	n, err := Select(0, &r, &w, &e, timeout)
	if err != nil || n == 0 {
		return n, err
	}
	n = 0
	for i := range fds {
		if r.IsSet(fds[i].Fd) {
			fds[i].Revents |= POLLIN
		}
		if w.IsSet(fds[i].Fd) {
			fds[i].Revents |= POLLOUT
		}
		if e.IsSet(fds[i].Fd) {
			if fds[i].Events&POLLPRI != 0 {
				fds[i].Revents |= POLLPRI
			} else {
				fds[i].Revents |= POLLERR
			}
		}
		if fds[i].Revents != 0 {
			n++
		}
	}
	return n, nil
}

// FD_SETSIZE is the number of sockets a select () poller takes. An FdSet
// itself
// has no limit: a Windows fd_set is a count and an array, which is sized
// here as needed.
const FD_SETSIZE = 16384

// FdSet is a Windows fd_set: buf[0] is fd_count (a u_int, padded to the
// size of a SOCKET), then the fd_array.
type FdSet struct {
	buf []uintptr
}

func (s *FdSet) n() int {
	if len(s.buf) == 0 {
		return 0
	}
	return int(uint32(s.buf[0]))
}

func (s *FdSet) find(fd Fd) int {
	for i, n := 1, s.n(); i <= n; i++ {
		if Fd(s.buf[i]) == fd {
			return i
		}
	}
	return -1
}

// Set is FD_SET: the socket is added once.
func (s *FdSet) Set(fd Fd) {
	if s.find(fd) >= 0 {
		return
	}
	n := s.n()
	if len(s.buf) == 0 {
		s.buf = make([]uintptr, 1, 16)
	}
	s.buf = append(s.buf[:1+n], uintptr(fd))
	s.buf[0] = uintptr(n + 1)
}

// Clear is FD_CLR: the order of the other sockets is kept.
func (s *FdSet) Clear(fd Fd) {
	i := s.find(fd)
	if i < 0 {
		return
	}
	n := s.n()
	copy(s.buf[i:], s.buf[i+1:1+n])
	s.buf = s.buf[:n]
	s.buf[0] = uintptr(n - 1)
}

// IsSet is FD_ISSET.
func (s *FdSet) IsSet(fd Fd) bool { return s.find(fd) >= 0 }

// Zero is FD_ZERO.
func (s *FdSet) Zero() {
	if len(s.buf) > 0 {
		s.buf = s.buf[:1]
		s.buf[0] = 0
	}
}

// CopyFrom makes s a copy of other.
func (s *FdSet) CopyFrom(other *FdSet) {
	s.buf = append(s.buf[:0], other.buf...)
}

func (s *FdSet) ptr() uintptr {
	if s == nil || s.n() == 0 {
		return 0
	}
	return uintptr(unsafe.Pointer(&s.buf[0]))
}

// Select is select (): nfd is ignored, timeout is in milliseconds, -1 for
// no limit. A nil or empty set is no set. With no socket at all, Winsock
// fails (WSAEINVAL): the call sleeps for the timeout instead.
func Select(nfd int, r, w, e *FdSet, timeout int) (int, error) {
	rp, wp, ep := r.ptr(), w.ptr(), e.ptr()
	if rp == 0 && wp == 0 && ep == 0 {
		return 0, sleep(timeout)
	}
	var tv *[2]int32 // struct timeval: two longs
	if timeout >= 0 {
		tv = &[2]int32{int32(timeout / 1000), int32(timeout % 1000 * 1000)}
	}
	r0, _, errno := syscall.SyscallN(procSelect.Addr(), 0, rp, wp, ep, uintptr(unsafe.Pointer(tv)))
	if int32(r0) == -1 {
		return -1, TranslateErrno(errno)
	}
	//  select () rewrote the counts; an empty set it was not given stays
	//  empty.
	for _, s := range []*FdSet{r, w, e} {
		if s != nil && len(s.buf) > 0 {
			s.buf = s.buf[:1+s.n()]
		}
	}
	return int(int32(r0)), nil
}

func sleep(timeout int) error {
	if timeout < 0 {
		return EINVAL
	}
	time.Sleep(time.Duration(timeout) * time.Millisecond)
	return nil
}
