//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package sys

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// Socket is socket (2), the socket being close-on-exec. Darwin has no
// SOCK_CLOEXEC: the flag is set afterwards, under the fork lock of the
// syscall package as the standard library does.
func Socket(domain, typ, proto int) (Fd, error) {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	fd, err := unix.Socket(domain, typ, proto)
	if err != nil {
		return RetiredFd, err
	}
	unix.CloseOnExec(fd)
	return fd, nil
}

// Accept accepts a connection, the new socket being close-on-exec.
func Accept(fd Fd) (Fd, Sockaddr, error) {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	nfd, sa, err := unix.Accept(fd)
	if err != nil {
		return RetiredFd, nil, err
	}
	unix.CloseOnExec(nfd)
	return nfd, sa, nil
}

func socketpair() ([2]int, error) {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	sv, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		return sv, err
	}
	unix.CloseOnExec(sv[0])
	unix.CloseOnExec(sv[1])
	return sv, nil
}
