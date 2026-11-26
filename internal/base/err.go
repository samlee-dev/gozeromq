package base

import (
	"fmt"
	"os"
	"runtime/debug"

	"github.com/samlee-dev/gozeromq/internal/sys"
)

// Errors are error values; an errno is a sys.Errno (syscall.Errno), the
// type the system call wrappers return, so that their errors are passed on
// unchanged. ErrnoOf gives the number back, for the C API. On Windows the
// numbers are those of the C runtime (see package sys).

// Standard errno values used by the library.
const (
	EINTR           = sys.EINTR
	EAGAIN          = sys.EAGAIN
	ENOMEM          = sys.ENOMEM
	EFAULT          = sys.EFAULT
	EINVAL          = sys.EINVAL
	EMFILE          = sys.EMFILE
	ENFILE          = sys.ENFILE
	ENOENT          = sys.ENOENT
	EBADF           = sys.EBADF
	EBUSY           = sys.EBUSY
	EEXIST          = sys.EEXIST
	ENODEV          = sys.ENODEV
	EACCES          = sys.EACCES
	EPIPE           = sys.EPIPE
	EPROTO          = sys.EPROTO
	ENOTSUP         = sys.ENOTSUP
	EPROTONOSUPPORT = sys.EPROTONOSUPPORT
	ENOBUFS         = sys.ENOBUFS
	ENETDOWN        = sys.ENETDOWN
	EADDRINUSE      = sys.EADDRINUSE
	EADDRNOTAVAIL   = sys.EADDRNOTAVAIL
	ECONNREFUSED    = sys.ECONNREFUSED
	EINPROGRESS     = sys.EINPROGRESS
	ENOTSOCK        = sys.ENOTSOCK
	EMSGSIZE        = sys.EMSGSIZE
	EAFNOSUPPORT    = sys.EAFNOSUPPORT
	ENETUNREACH     = sys.ENETUNREACH
	ECONNABORTED    = sys.ECONNABORTED
	ECONNRESET      = sys.ECONNRESET
	ENOTCONN        = sys.ENOTCONN
	ETIMEDOUT       = sys.ETIMEDOUT
	EHOSTUNREACH    = sys.EHOSTUNREACH
	ENETRESET       = sys.ENETRESET
	EWOULDBLOCK     = sys.EWOULDBLOCK
	ENAMETOOLONG    = sys.ENAMETOOLONG
	ENOPROTOOPT     = sys.ENOPROTOOPT
	EDESTADDRREQ    = sys.EDESTADDRREQ
	EISCONN         = sys.EISCONN
	EOPNOTSUPP      = sys.EOPNOTSUPP
)

// Native 0MQ error codes (zmq.h).
const (
	EFSM           = sys.Errno(ZMQ_HAUSNUMERO + 51)
	ENOCOMPATPROTO = sys.Errno(ZMQ_HAUSNUMERO + 52)
	ETERM          = sys.Errno(ZMQ_HAUSNUMERO + 53)
	EMTHREAD       = sys.Errno(ZMQ_HAUSNUMERO + 54)
)

// ErrnoToString returns the message of an errno, including the 0MQ ones.
func ErrnoToString(errno int) string {
	switch sys.Errno(errno) {
	case EFSM:
		return "Operation cannot be accomplished in current state"
	case ENOCOMPATPROTO:
		return "The protocol is not compatible with the socket type"
	case ETERM:
		return "Context was terminated"
	case EMTHREAD:
		return "No thread available"
	case EHOSTUNREACH:
		return "Host unreachable"
	default:
		return sys.ErrnoString(sys.Errno(errno))
	}
}

// ZmqAbort prints errmsg and a stack trace, then exits the process.
func ZmqAbort(errmsg string) {
	fmt.Fprintln(os.Stderr, errmsg)
	debug.PrintStack()
	os.Exit(134)
}

// ZmqAssert aborts when x is false.
func ZmqAssert(x bool) {
	if !x {
		ZmqAbort("Assertion failed")
	}
}

// ErrnoAssert aborts when x is false; err is the error that made x false.
func ErrnoAssert(x bool, err error) {
	if !x {
		ZmqAbort(ErrnoToString(ErrnoOf(err)))
	}
}

// NoError aborts when err is not nil.
func NoError(err error) {
	if err != nil {
		ZmqAbort(ErrnoToString(ErrnoOf(err)))
	}
}

// ErrnoOf returns the errno of an error, for the C API: 0 for nil, EINVAL
// for an error that is not an errno.
func ErrnoOf(err error) int {
	if err == nil {
		return 0
	}
	if errno, ok := err.(sys.Errno); ok {
		return int(errno)
	}
	return int(EINVAL)
}

// PosixAssert aborts when the errno x is not 0.
func PosixAssert(x int) {
	if x != 0 {
		ZmqAbort(ErrnoToString(x))
	}
}
