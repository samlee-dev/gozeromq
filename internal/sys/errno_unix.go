//go:build unix

package sys

import "golang.org/x/sys/unix"

// The errno values of the system.
const (
	EINTR           = unix.EINTR
	EAGAIN          = unix.EAGAIN
	ENOMEM          = unix.ENOMEM
	EFAULT          = unix.EFAULT
	EINVAL          = unix.EINVAL
	EMFILE          = unix.EMFILE
	ENFILE          = unix.ENFILE
	ENOENT          = unix.ENOENT
	EBADF           = unix.EBADF
	EBUSY           = unix.EBUSY
	EEXIST          = unix.EEXIST
	ENODEV          = unix.ENODEV
	EACCES          = unix.EACCES
	EPIPE           = unix.EPIPE
	EPROTO          = unix.EPROTO
	ENOTSUP         = unix.ENOTSUP
	EPROTONOSUPPORT = unix.EPROTONOSUPPORT
	ENOBUFS         = unix.ENOBUFS
	ENETDOWN        = unix.ENETDOWN
	EADDRINUSE      = unix.EADDRINUSE
	EADDRNOTAVAIL   = unix.EADDRNOTAVAIL
	ECONNREFUSED    = unix.ECONNREFUSED
	EINPROGRESS     = unix.EINPROGRESS
	ENOTSOCK        = unix.ENOTSOCK
	EMSGSIZE        = unix.EMSGSIZE
	EAFNOSUPPORT    = unix.EAFNOSUPPORT
	ENETUNREACH     = unix.ENETUNREACH
	ECONNABORTED    = unix.ECONNABORTED
	ECONNRESET      = unix.ECONNRESET
	ENOTCONN        = unix.ENOTCONN
	ETIMEDOUT       = unix.ETIMEDOUT
	EHOSTUNREACH    = unix.EHOSTUNREACH
	ENETRESET       = unix.ENETRESET
	EWOULDBLOCK     = unix.EWOULDBLOCK
	ENAMETOOLONG    = unix.ENAMETOOLONG
	ENOPROTOOPT     = unix.ENOPROTOOPT
	EDESTADDRREQ    = unix.EDESTADDRREQ
	EISCONN         = unix.EISCONN
	EOPNOTSUPP      = unix.EOPNOTSUPP
)

// ErrnoString is strerror (errno).
func ErrnoString(errno Errno) string {
	return errno.Error()
}

// SocketError is the error a SO_ERROR value stands for, nil for 0.
func SocketError(soError int) error {
	if soError == 0 {
		return nil
	}
	return unix.Errno(soError)
}
