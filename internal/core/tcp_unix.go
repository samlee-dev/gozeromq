//go:build unix

package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"

	"golang.org/x/sys/unix"
)

// The Unix versions of the TCP and IP socket helpers; the socket options
// that differ between Unix systems are in the sockopt_<system>.go files.

// TuneTcpKeepalives tunes TCP keep-alives.
func TuneTcpKeepalives(s base.Fd, keepalive int, keepaliveCnt int, keepaliveIdle int, keepaliveIntvl int) error {
	//  Tuning TCP keep-alives if platform allows it
	//  All values = -1 means skip and leave it for OS
	if keepalive != -1 {
		err := TcpSetsockoptInt(s, sys.SOL_SOCKET, sys.SO_KEEPALIVE, keepalive)
		AssertSuccessOrRecoverable(s, err)
		if err != nil {
			return err
		}

		if tcpKeepcnt != -1 && keepaliveCnt != -1 {
			err := TcpSetsockoptInt(s, sys.IPPROTO_TCP, tcpKeepcnt, keepaliveCnt)
			AssertSuccessOrRecoverable(s, err)
			if err != nil {
				return err
			}
		}

		//  TCP_KEEPIDLE, or TCP_KEEPALIVE where that is its name.
		if tcpKeepidle != -1 && keepaliveIdle != -1 {
			err := TcpSetsockoptInt(s, sys.IPPROTO_TCP, tcpKeepidle, keepaliveIdle)
			AssertSuccessOrRecoverable(s, err)
			if err != nil {
				return err
			}
		}

		if tcpKeepintvl != -1 && keepaliveIntvl != -1 {
			err := TcpSetsockoptInt(s, sys.IPPROTO_TCP, tcpKeepintvl, keepaliveIntvl)
			AssertSuccessOrRecoverable(s, err)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// TuneTcpMaxrt tunes TCP max retransmit
// timeout.
func TuneTcpMaxrt(sockfd base.Fd, timeout int) error {
	if timeout <= 0 {
		return nil
	}

	if tcpUserTimeout == -1 {
		return nil
	}
	err := TcpSetsockoptInt(sockfd, sys.IPPROTO_TCP, tcpUserTimeout, timeout)
	AssertSuccessOrRecoverable(sockfd, err)
	return err
}

// TcpTuneLoopbackFastPath enables the TCP loopback fast path, which only
// exists on Windows: it does nothing here.
func TcpTuneLoopbackFastPath(socket base.Fd) {
}

// TuneTcpBusyPoll sets SO_BUSY_POLL on the socket when busyPoll is positive,
// where the system has it.
func TuneTcpBusyPoll(socket base.Fd, busyPoll int) {
	if soBusyPoll != -1 && busyPoll > 0 {
		err := TcpSetsockoptInt(socket, sys.SOL_SOCKET, soBusyPoll, busyPoll)
		AssertSuccessOrRecoverable(socket, err)
	}
}

// setIpv6Tclass sets IPV6_TCLASS, for SetIpTypeOfService.
func setIpv6Tclass(s base.Fd, iptos int) {
	if ipv6Tclass == -1 {
		return
	}
	err := sys.SetsockoptInt(s, sys.IPPROTO_IPV6, ipv6Tclass, iptos)

	//  If IPv6 is not enabled ENOPROTOOPT will be returned on Linux and
	//  EINVAL on OSX
	if err != nil {
		base.ErrnoAssert(err == base.ENOPROTOOPT || err == base.EINVAL, err)
	}
}

// SetSocketPriority sets the protocol-defined priority for the underlying
// socket, where the system has SO_PRIORITY.
func SetSocketPriority(s base.Fd, priority int) {
	if soPriority == -1 {
		return
	}
	err := sys.SetsockoptInt(s, sys.SOL_SOCKET, soPriority, priority)
	base.NoError(err)
}

// SetNosigpipe sets the SO_NOSIGPIPE option for the underlying socket. Return
// 0 on success, -1 if the connection has been closed by the peer. Linux has no
// SO_NOSIGPIPE: nothing to do there.
func SetNosigpipe(s base.Fd) int {
	if soNosigpipe == -1 {
		return 0
	}
	//  Make sure that SIGPIPE signal is not generated when writing to a
	//  connection that was already closed by the peer.
	//  As per POSIX spec, EINVAL will be returned if the socket was valid but
	//  the connection has been reset by the peer. Return an error so that the
	//  socket can be closed and the connection retried if necessary.
	err := sys.SetsockoptInt(s, sys.SOL_SOCKET, soNosigpipe, 1)
	if err == base.EINVAL {
		return -1
	}
	base.NoError(err)
	return 0
}

// BindToDevice binds the underlying socket to the given device, eg. VRF or
// interface. Fails with ENOTSUP where the system has no SO_BINDTODEVICE.
func BindToDevice(s base.Fd, boundDevice string) error {
	if soBindToDevice == -1 {
		return base.ENOTSUP
	}
	err := unix.SetsockoptString(s, sys.SOL_SOCKET, soBindToDevice, boundDevice)
	if err != nil {
		AssertSuccessOrRecoverable(s, err)
		return err
	}
	return nil
}

// recoverableSocketError tells whether err, the error of a socket,
// is one AssertSuccessOrRecoverable lets through.
func recoverableSocketError(err error) bool {
	return err == base.ECONNREFUSED || err == base.ECONNRESET ||
		err == base.ECONNABORTED || err == base.EINTR ||
		err == base.ETIMEDOUT || err == base.EHOSTUNREACH ||
		err == base.ENETUNREACH || err == base.ENETDOWN ||
		err == base.ENETRESET || err == base.EINVAL
}
