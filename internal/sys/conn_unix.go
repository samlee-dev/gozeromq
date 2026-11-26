//go:build unix

package sys

import (
	"net"
	"os"
)

// NewConn turns the stream socket fd into a net.Conn, served by the
// runtime's network poller. fd itself is closed: the net.Conn has its own
// duplicate.
func NewConn(fd Fd, name string) (net.Conn, error) {
	f := os.NewFile(uintptr(fd), name)
	conn, err := net.FileConn(f)
	f.Close()
	return conn, err
}
