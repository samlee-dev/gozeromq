package sys

import (
	"syscall"

	"golang.org/x/sys/windows"
)

// The errno values of the C runtime (errno.h of the UCRT, which MSVC and
// MinGW-w64 share). zmq.h defines ENOTSUP and the others only where
// errno.h does not, so these are the values a C program sees.
const (
	ENOENT          = Errno(2)
	EINTR           = Errno(4)
	EBADF           = Errno(9)
	EAGAIN          = Errno(11)
	ENOMEM          = Errno(12)
	EACCES          = Errno(13)
	EFAULT          = Errno(14)
	EBUSY           = Errno(16)
	EEXIST          = Errno(17)
	ENODEV          = Errno(19)
	EINVAL          = Errno(22)
	ENFILE          = Errno(23)
	EMFILE          = Errno(24)
	EPIPE           = Errno(32)
	ENAMETOOLONG    = Errno(38)
	ENOTEMPTY       = Errno(41)
	EADDRINUSE      = Errno(100)
	EADDRNOTAVAIL   = Errno(101)
	EAFNOSUPPORT    = Errno(102)
	ECONNABORTED    = Errno(106)
	ECONNREFUSED    = Errno(107)
	ECONNRESET      = Errno(108)
	EDESTADDRREQ    = Errno(109)
	EHOSTUNREACH    = Errno(110)
	EINPROGRESS     = Errno(112)
	EISCONN         = Errno(113)
	EMSGSIZE        = Errno(115)
	ENETDOWN        = Errno(116)
	ENETRESET       = Errno(117)
	ENETUNREACH     = Errno(118)
	ENOBUFS         = Errno(119)
	ENOPROTOOPT     = Errno(123)
	ENOTCONN        = Errno(126)
	ENOTSOCK        = Errno(128)
	ENOTSUP         = Errno(129)
	EOPNOTSUPP      = Errno(130)
	EPROTO          = Errno(134)
	EPROTONOSUPPORT = Errno(135)
	ETIMEDOUT       = Errno(138)
	EWOULDBLOCK     = Errno(140)
)

// errnoStrings are the messages of the errno values, in the words Go uses
// for them on Unix.
var errnoStrings = map[Errno]string{
	ENOENT:          "no such file or directory",
	EINTR:           "interrupted system call",
	EBADF:           "bad file descriptor",
	EAGAIN:          "resource temporarily unavailable",
	ENOMEM:          "cannot allocate memory",
	EACCES:          "permission denied",
	EFAULT:          "bad address",
	EBUSY:           "device or resource busy",
	EEXIST:          "file exists",
	ENODEV:          "no such device",
	EINVAL:          "invalid argument",
	ENFILE:          "too many open files in system",
	EMFILE:          "too many open files",
	EPIPE:           "broken pipe",
	ENAMETOOLONG:    "file name too long",
	ENOTEMPTY:       "directory not empty",
	EADDRINUSE:      "address already in use",
	EADDRNOTAVAIL:   "cannot assign requested address",
	EAFNOSUPPORT:    "address family not supported by protocol",
	ECONNABORTED:    "software caused connection abort",
	ECONNREFUSED:    "connection refused",
	ECONNRESET:      "connection reset by peer",
	EDESTADDRREQ:    "destination address required",
	EHOSTUNREACH:    "no route to host",
	EINPROGRESS:     "operation now in progress",
	EISCONN:         "transport endpoint is already connected",
	EMSGSIZE:        "message too long",
	ENETDOWN:        "network is down",
	ENETRESET:       "network dropped connection on reset",
	ENETUNREACH:     "network is unreachable",
	ENOBUFS:         "no buffer space available",
	ENOPROTOOPT:     "protocol not available",
	ENOTCONN:        "transport endpoint is not connected",
	ENOTSOCK:        "socket operation on non-socket",
	ENOTSUP:         "operation not supported",
	EOPNOTSUPP:      "operation not supported on transport endpoint",
	EPROTO:          "protocol error",
	EPROTONOSUPPORT: "protocol not supported",
	ETIMEDOUT:       "connection timed out",
	EWOULDBLOCK:     "operation would block",
}

// ErrnoString is strerror (errno).
func ErrnoString(errno Errno) string {
	if s, ok := errnoStrings[errno]; ok {
		return s
	}
	return errno.Error()
}

// Winsock error codes (winerror.h).
const (
	wsaeintr           = 10004
	wsaebadf           = 10009
	wsaeacces          = 10013
	wsaefault          = 10014
	wsaeinval          = 10022
	wsaemfile          = 10024
	wsaewouldblock     = 10035
	wsaeinprogress     = 10036
	wsaealready        = 10037
	wsaenotsock        = 10038
	wsaedestaddrreq    = 10039
	wsaemsgsize        = 10040
	wsaeprototype      = 10041
	wsaenoprotoopt     = 10042
	wsaeprotonosupport = 10043
	wsaesocktnosupport = 10044
	wsaeopnotsupp      = 10045
	wsaepfnosupport    = 10046
	wsaeafnosupport    = 10047
	wsaeaddrinuse      = 10048
	wsaeaddrnotavail   = 10049
	wsaenetdown        = 10050
	wsaenetunreach     = 10051
	wsaenetreset       = 10052
	wsaeconnaborted    = 10053
	wsaeconnreset      = 10054
	wsaenobufs         = 10055
	wsaeisconn         = 10056
	wsaenotconn        = 10057
	wsaeshutdown       = 10058
	wsaetimedout       = 10060
	wsaeconnrefused    = 10061
	wsaenametoolong    = 10063
	wsaehostdown       = 10064
	wsaehostunreach    = 10065
)

// wsaErrnos gives the errno of each Winsock error. The code above this
// package checks the errno values Unix gives: WSAEWOULDBLOCK is EAGAIN,
// WSAESHUTDOWN is EPIPE (as a send after shutdown is on Unix), and
// WSAEHOSTDOWN is EHOSTUNREACH. The errors with no counterpart are
// EFAULT. README.md ("Windows") lists where this differs from libzmq.
var wsaErrnos = map[syscall.Errno]Errno{
	wsaeintr:           EINTR,
	wsaebadf:           EBADF,
	wsaeacces:          EACCES,
	wsaefault:          EFAULT,
	wsaeinval:          EINVAL,
	wsaemfile:          EMFILE,
	wsaewouldblock:     EAGAIN,
	wsaeinprogress:     EAGAIN,
	wsaealready:        EAGAIN,
	wsaenotsock:        ENOTSOCK,
	wsaedestaddrreq:    EDESTADDRREQ,
	wsaemsgsize:        EMSGSIZE,
	wsaeprototype:      EFAULT,
	wsaenoprotoopt:     ENOPROTOOPT,
	wsaeprotonosupport: EPROTONOSUPPORT,
	wsaesocktnosupport: EFAULT,
	wsaeopnotsupp:      EOPNOTSUPP,
	wsaepfnosupport:    EPROTONOSUPPORT,
	wsaeafnosupport:    EAFNOSUPPORT,
	wsaeaddrinuse:      EADDRINUSE,
	wsaeaddrnotavail:   EADDRNOTAVAIL,
	wsaenetdown:        ENETDOWN,
	wsaenetunreach:     ENETUNREACH,
	wsaenetreset:       ENETRESET,
	wsaeconnaborted:    ECONNABORTED,
	wsaeconnreset:      ECONNRESET,
	wsaenobufs:         ENOBUFS,
	wsaeisconn:         EISCONN,
	wsaenotconn:        ENOTCONN,
	wsaeshutdown:       EPIPE,
	wsaetimedout:       ETIMEDOUT,
	wsaeconnrefused:    ECONNREFUSED,
	wsaenametoolong:    ENAMETOOLONG,
	wsaehostdown:       EHOSTUNREACH,
	wsaehostunreach:    EHOSTUNREACH,

	//  Win32 errors of the file system calls.
	windows.ERROR_FILE_NOT_FOUND:       ENOENT,
	windows.ERROR_PATH_NOT_FOUND:       ENOENT,
	windows.ERROR_ACCESS_DENIED:        EACCES,
	windows.ERROR_NOT_ENOUGH_MEMORY:    ENOMEM,
	windows.ERROR_INVALID_PARAMETER:    EINVAL,
	windows.ERROR_FILE_EXISTS:          EEXIST,
	windows.ERROR_ALREADY_EXISTS:       EEXIST,
	windows.ERROR_DIR_NOT_EMPTY:        ENOTEMPTY,
	windows.ERROR_FILENAME_EXCED_RANGE: ENAMETOOLONG,

	//  The errno values the syscall package invents on Windows, which
	//  golang.org/x/sys/windows returns for some invalid arguments.
	syscall.EINVAL:       EINVAL,
	syscall.EAFNOSUPPORT: EAFNOSUPPORT,
	syscall.ENOTSUP:      ENOTSUP,
	syscall.EWINDOWS:     ENOTSUP,
}

// TranslateErrno returns the errno a Windows error stands for: err itself
// when it is none of the errors translated, or already an errno value of
// this package (the codes of the two kinds overlap: translating twice must
// not change an errno).
func TranslateErrno(err error) error {
	if e, ok := err.(syscall.Errno); ok {
		if _, ours := errnoStrings[e]; ours {
			return err
		}
		if errno, ok := wsaErrnos[e]; ok {
			return errno
		}
	}
	return err
}

func translateErrno(err error) error { return TranslateErrno(err) }

// SocketError is the error a SO_ERROR value (a Winsock error code) stands
// for, nil for 0.
func SocketError(soError int) error {
	if soError == 0 {
		return nil
	}
	return TranslateErrno(syscall.Errno(soError))
}
