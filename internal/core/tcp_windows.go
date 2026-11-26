package core

import (
	"unsafe"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"

	"golang.org/x/sys/windows"
)

// The Windows versions of the TCP and IP socket helpers.

const (
	tcpMaxrt            = 5          // TCP_MAXRT
	sioLoopbackFastPath = 0x98000010 // SIO_LOOPBACK_FAST_PATH
)

// TuneTcpKeepalives tunes TCP keep-alives: SIO_KEEPALIVE_VALS, which sets
// the idle time and the interval (in milliseconds) but not the count.
func TuneTcpKeepalives(s base.Fd, keepalive int, keepaliveCnt int, keepaliveIdle int, keepaliveIntvl int) error {
	if keepalive != -1 {
		var opts windows.TCPKeepalive
		opts.OnOff = uint32(keepalive)
		opts.Time = 7200000
		if keepaliveIdle != -1 {
			opts.Time = uint32(keepaliveIdle * 1000)
		}
		opts.Interval = 1000
		if keepaliveIntvl != -1 {
			opts.Interval = uint32(keepaliveIntvl * 1000)
		}
		var numBytesReturned uint32
		err := windows.WSAIoctl(s, windows.SIO_KEEPALIVE_VALS,
			(*byte)(unsafe.Pointer(&opts)), uint32(unsafe.Sizeof(opts)),
			nil, 0, &numBytesReturned, nil, 0)
		if err != nil {
			err = sys.TranslateErrno(err)
		}
		AssertSuccessOrRecoverable(s, err)
		if err != nil {
			return err
		}
	}
	return nil
}

// TuneTcpMaxrt tunes TCP max retransmit timeout: TCP_MAXRT, in seconds.
func TuneTcpMaxrt(sockfd base.Fd, timeout int) error {
	if timeout <= 0 {
		return nil
	}
	err := TcpSetsockoptInt(sockfd, sys.IPPROTO_TCP, tcpMaxrt, timeout/1000)
	AssertSuccessOrRecoverable(sockfd, err)
	return err
}

// TcpTuneLoopbackFastPath enables the TCP loopback fast path
// (SIO_LOOPBACK_FAST_PATH), where Windows has it (8 and Server 2012 on).
func TcpTuneLoopbackFastPath(socket base.Fd) {
	sioLoopbackFastpath := int32(1)
	var numberOfBytesReturned uint32
	err := windows.WSAIoctl(socket, sioLoopbackFastPath,
		(*byte)(unsafe.Pointer(&sioLoopbackFastpath)), uint32(unsafe.Sizeof(sioLoopbackFastpath)),
		nil, 0, &numberOfBytesReturned, nil, 0)
	if err != nil {
		//  WSAEOPNOTSUPP: this system is older, and the call is not
		//  supported.
		base.ErrnoAssert(sys.TranslateErrno(err) == base.EOPNOTSUPP, err)
	}
}

// TuneTcpBusyPoll does nothing: there is no SO_BUSY_POLL on Windows.
func TuneTcpBusyPoll(socket base.Fd, busyPoll int) {
}

// setIpv6Tclass does nothing: Windows does not support IPV6_TCLASS.
func setIpv6Tclass(s base.Fd, iptos int) {
}

// SetSocketPriority does nothing: there is no SO_PRIORITY on Windows.
func SetSocketPriority(s base.Fd, priority int) {
}

// SetNosigpipe does nothing: there is no SIGPIPE on Windows.
func SetNosigpipe(s base.Fd) int {
	return 0
}

// BindToDevice fails with ENOTSUP: there is no SO_BINDTODEVICE on Windows.
func BindToDevice(s base.Fd, boundDevice string) error {
	return base.ENOTSUP
}

// recoverableSocketError tells whether err, the error of a socket,
// is one AssertSuccessOrRecoverable lets through: on Windows also
// WSAEACCES and WSAEADDRINUSE.
func recoverableSocketError(err error) bool {
	return err == base.ECONNREFUSED || err == base.ECONNRESET ||
		err == base.ECONNABORTED || err == base.EINTR ||
		err == base.ETIMEDOUT || err == base.EHOSTUNREACH ||
		err == base.ENETUNREACH || err == base.ENETDOWN ||
		err == base.ENETRESET || err == base.EACCES ||
		err == base.EINVAL || err == base.EADDRINUSE
}
