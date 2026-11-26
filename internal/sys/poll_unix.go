//go:build unix

package sys

import (
	"unsafe"

	"golang.org/x/sys/unix"
)

// PollFd is a struct pollfd.
type PollFd = unix.PollFd

// PollFdFd is the type of PollFd.Fd: PollFd{Fd: PollFdFd (fd)}.
type PollFdFd = int32

// Events of poll ().
const (
	POLLIN   = unix.POLLIN
	POLLPRI  = unix.POLLPRI
	POLLOUT  = unix.POLLOUT
	POLLERR  = unix.POLLERR
	POLLHUP  = unix.POLLHUP
	POLLNVAL = unix.POLLNVAL
)

// Poll is poll (2): timeout in milliseconds, -1 for no limit.
func Poll(fds []PollFd, timeout int) (int, error) {
	return unix.Poll(fds, timeout)
}

// FD_SETSIZE is the number of descriptors an FdSet can hold: select ()
// takes descriptors up to FD_SETSIZE - 1.
const FD_SETSIZE = int(unsafe.Sizeof(unix.FdSet{})) * 8

// FdSet is an fd_set.
type FdSet struct {
	set unix.FdSet
}

func (s *FdSet) Set(fd Fd)        { s.set.Set(fd) }
func (s *FdSet) Clear(fd Fd)      { s.set.Clear(fd) }
func (s *FdSet) IsSet(fd Fd) bool { return s.set.IsSet(fd) }
func (s *FdSet) Zero()            { s.set.Zero() }

// CopyFrom makes s a copy of other.
func (s *FdSet) CopyFrom(other *FdSet) { s.set = other.set }

// Select is select (2) on the descriptors below nfd: timeout in
// milliseconds, -1 for no limit. A nil set is no set.
func Select(nfd int, r, w, e *FdSet, timeout int) (int, error) {
	var tv *unix.Timeval
	if timeout >= 0 {
		tv = &unix.Timeval{}
		*tv = unix.NsecToTimeval(int64(timeout) * 1000000)
	}
	return unix.Select(nfd, fdSetOf(r), fdSetOf(w), fdSetOf(e), tv)
}

func fdSetOf(s *FdSet) *unix.FdSet {
	if s == nil {
		return nil
	}
	return &s.set
}
