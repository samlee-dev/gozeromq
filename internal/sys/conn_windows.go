package sys

import (
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"golang.org/x/sys/windows"
)

// NewConn turns the stream socket fd into a net.Conn, which takes
// ownership of it. net.FileConn is not implemented on Windows: the socket
// is made blocking, and each Read and Write is one blocking recv () or
// send (), holding a thread while it waits. Deadlines are not supported.
func NewConn(fd Fd, name string) (net.Conn, error) {
	//  A socket that was given to WSAEventSelect cannot be made blocking
	//  before the association is cancelled.
	WSAEventSelect(fd, 0, 0)
	if err := SetNonblock(fd, false); err != nil {
		Close(fd)
		return nil, err
	}
	return &sockConn{fd: fd}, nil
}

type sockConn struct {
	fd        Fd
	closeOnce sync.Once
}

var errDeadline = errors.New("deadlines are not supported")

func (c *sockConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	n, err := Recv(c.fd, p)
	if err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

func (c *sockConn) Write(p []byte) (int, error) {
	written := 0
	for written < len(p) {
		n, err := Send(c.fd, p[written:])
		if err != nil {
			return written, err
		}
		written += n
	}
	return written, nil
}

func (c *sockConn) Close() error {
	err := error(nil)
	c.closeOnce.Do(func() {
		windows.Shutdown(c.fd, windows.SHUT_RDWR)
		err = Close(c.fd)
	})
	return err
}

func (c *sockConn) LocalAddr() net.Addr                { return sockaddrToAddr(Getsockname(c.fd)) }
func (c *sockConn) RemoteAddr() net.Addr               { return sockaddrToAddr(Getpeername(c.fd)) }
func (c *sockConn) SetDeadline(t time.Time) error      { return errDeadline }
func (c *sockConn) SetReadDeadline(t time.Time) error  { return errDeadline }
func (c *sockConn) SetWriteDeadline(t time.Time) error { return errDeadline }

func sockaddrToAddr(sa Sockaddr, err error) net.Addr {
	switch sa := sa.(type) {
	case *SockaddrInet4:
		return &net.TCPAddr{IP: net.IP(sa.Addr[:]).To16(), Port: sa.Port}
	case *SockaddrInet6:
		return &net.TCPAddr{IP: net.IP(sa.Addr[:]), Port: sa.Port}
	case *SockaddrUnix:
		return &net.UnixAddr{Name: sa.Name, Net: "unix"}
	}
	return nil
}
