//go:build unix

package sys

import "golang.org/x/sys/unix"

// Close closes the descriptor.
func Close(fd Fd) error {
	return unix.Close(fd)
}

// Recv is recv (fd, p, len (p), 0).
func Recv(fd Fd, p []byte) (int, error) {
	return unix.Read(fd, p)
}

// Send is send (fd, p, len (p), 0).
func Send(fd Fd, p []byte) (int, error) {
	return unix.Write(fd, p)
}

func Bind(fd Fd, sa Sockaddr) error {
	return unix.Bind(fd, sa)
}

// Connect connects the socket; a non-blocking socket fails with
// EINPROGRESS while the connection is made.
func Connect(fd Fd, sa Sockaddr) error {
	return unix.Connect(fd, sa)
}

func Listen(fd Fd, backlog int) error {
	return unix.Listen(fd, backlog)
}

func Getsockname(fd Fd) (Sockaddr, error) {
	return unix.Getsockname(fd)
}

func Getpeername(fd Fd) (Sockaddr, error) {
	return unix.Getpeername(fd)
}

func GetsockoptInt(fd Fd, level, opt int) (int, error) {
	return unix.GetsockoptInt(fd, level, opt)
}

func SetsockoptInt(fd Fd, level, opt, value int) error {
	return unix.SetsockoptInt(fd, level, opt, value)
}

func SetsockoptInet4Addr(fd Fd, level, opt int, value [4]byte) error {
	return unix.SetsockoptInet4Addr(fd, level, opt, value)
}

func SetsockoptIPMreq(fd Fd, level, opt int, mreq *IPMreq) error {
	return unix.SetsockoptIPMreq(fd, level, opt, mreq)
}

func SetsockoptIPv6Mreq(fd Fd, level, opt int, mreq *IPv6Mreq) error {
	return unix.SetsockoptIPv6Mreq(fd, level, opt, mreq)
}

func Sendto(fd Fd, p []byte, flags int, to Sockaddr) error {
	return unix.Sendto(fd, p, flags, to)
}

func Recvfrom(fd Fd, p []byte, flags int) (int, Sockaddr, error) {
	return unix.Recvfrom(fd, p, flags)
}

// SetNonblock sets the socket into non-blocking mode, or back.
func SetNonblock(fd Fd, nonblocking bool) error {
	return unix.SetNonblock(fd, nonblocking)
}

// StreamPair returns two connected stream sockets: socketpair (AF_UNIX,
// SOCK_STREAM), close-on-exec.
func StreamPair() (Fd, Fd, error) {
	sv, err := socketpair()
	if err != nil {
		return RetiredFd, RetiredFd, err
	}
	return sv[0], sv[1], nil
}

// HaveIPC tells whether the system has unix-domain sockets: Unix has.
func HaveIPC() bool {
	return true
}
