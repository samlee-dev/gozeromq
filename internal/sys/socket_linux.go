package sys

import "golang.org/x/sys/unix"

// Socket is socket (2), the socket being close-on-exec.
func Socket(domain, typ, proto int) (Fd, error) {
	return unix.Socket(domain, typ|unix.SOCK_CLOEXEC, proto)
}

// Accept accepts a connection, the new socket being close-on-exec.
func Accept(fd Fd) (Fd, Sockaddr, error) {
	return unix.Accept4(fd, unix.SOCK_CLOEXEC)
}

func socketpair() ([2]int, error) {
	return unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
}
