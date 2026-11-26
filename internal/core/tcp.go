package core

import (
	"runtime"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// TuneTcpSocket tunes the supplied TCP socket
// for the best latency.
func TuneTcpSocket(s base.Fd) error {
	//  Disable Nagle's algorithm. We are doing data batching on 0MQ level,
	//  so using Nagle wouldn't improve throughput in anyway, but it would
	//  hurt latency.
	nodelay := 1
	err := TcpSetsockoptInt(s, sys.IPPROTO_TCP, sys.TCP_NODELAY, nodelay)
	AssertSuccessOrRecoverable(s, err)
	if err != nil {
		return err
	}

	return nil
}

// SetTcpSendBuffer sets the socket send
// buffer size.
func SetTcpSendBuffer(sockfd base.Fd, bufsize int) error {
	err := TcpSetsockoptInt(sockfd, sys.SOL_SOCKET, sys.SO_SNDBUF, bufsize)
	AssertSuccessOrRecoverable(sockfd, err)
	return err
}

// SetTcpReceiveBuffer sets the socket
// receive buffer size.
func SetTcpReceiveBuffer(sockfd base.Fd, bufsize int) error {
	err := TcpSetsockoptInt(sockfd, sys.SOL_SOCKET, sys.SO_RCVBUF, bufsize)
	AssertSuccessOrRecoverable(sockfd, err)
	return err
}

// TcpWrite writes data to the socket. Returns the
// number of bytes actually written (even zero is to be considered to be a
// success). In case of error or orderly shutdown by the other peer -1 and
// an error are returned.
func TcpWrite(s base.Fd, data []byte) (int, error) {
	//  write(2) is send(2) with no flags. It is called once: when the
	//  socket is not ready the poller will tell when to try again.
	nbytes, err := sys.Send(s, data)

	//  Several errors are OK. When speculative write is being done we may not
	//  be able to write a single byte from the socket. Also, SIGSTOP issued
	//  by a debugging tool can result in EINTR error.
	if err != nil &&
		(err == base.EAGAIN || err == base.EWOULDBLOCK || err == base.EINTR) {
		return 0, nil
	}

	//  Circumvent a Windows bug:
	//  See https://support.microsoft.com/en-us/kb/201213
	//  See https://zeromq.jira.com/browse/LIBZMQ-195
	if err == base.ENOBUFS && runtime.GOOS == "windows" {
		return 0, nil
	}

	//  Signalise peer failure.
	if err != nil {
		base.ErrnoAssert(err != base.EACCES && err != base.EBADF && err != base.EDESTADDRREQ &&
			err != base.EFAULT && err != base.EISCONN &&
			err != base.EMSGSIZE && err != base.ENOMEM &&
			err != base.ENOTSOCK && err != base.EOPNOTSUPP, err)
		return -1, err
	}

	return nbytes, nil
}

// TcpRead reads data from the socket (up to
// len(data) bytes). Returns the number of bytes actually read, or -1 and
// an error. Zero indicates the peer has closed the connection.
func TcpRead(s base.Fd, data []byte) (int, error) {
	//  read(2) is recv(2) with no flags. It is called once: when the
	//  socket is not ready the poller will tell when to try again.
	rc, err := sys.Recv(s, data)

	//  Several errors are OK. When speculative read is being done we may not
	//  be able to read a single byte from the socket. Also, SIGSTOP issued
	//  by a debugging tool can result in EINTR error.
	if err != nil {
		rc = -1
		base.ErrnoAssert(err != base.EBADF && err != base.EFAULT && err != base.ENOMEM &&
			err != base.ENOTSOCK, err)
		if err == base.EWOULDBLOCK || err == base.EINTR {
			err = base.EAGAIN
		}
	}

	return rc, err
}

// TcpOpenSocket resolves the given address
// string, opens a socket and sets socket options according to the passed
// options. On success, returns the socket descriptor and assigns the
// resolved address to outTcpAddr. In case of an error, RetiredFd is
// returned, and the value of outTcpAddr is undefined. The error describes
// the cause of the error.
func TcpOpenSocket(address string, options *Options, local bool, fallbackToIpv4 bool, outTcpAddr *ip.TcpAddress) (base.Fd, error) {
	var s base.Fd

	//  Convert the textual address into address structure.
	err := outTcpAddr.Resolve(address, local, options.Ipv6)
	if err != nil {
		return base.RetiredFd, err
	}

	//  Create the socket.
	s, err = OpenSocket(outTcpAddr.Family(), sys.SOCK_STREAM, sys.IPPROTO_TCP)

	//  IPv6 address family not supported, try automatic downgrade to IPv4.
	if s == base.RetiredFd && fallbackToIpv4 &&
		outTcpAddr.Family() == sys.AF_INET6 && err == base.EAFNOSUPPORT &&
		options.Ipv6 {
		err = outTcpAddr.Resolve(address, local, false)
		if err != nil {
			return base.RetiredFd, err
		}
		s, err = OpenSocket(sys.AF_INET, sys.SOCK_STREAM, sys.IPPROTO_TCP)
	}

	if s == base.RetiredFd {
		return base.RetiredFd, err
	}

	//  On some systems, IPv4 mapping in IPv6 sockets is disabled by default.
	//  Switch it on in such cases.
	if outTcpAddr.Family() == sys.AF_INET6 {
		EnableIpv4Mapping(s)
	}

	// Set the IP Type-Of-Service priority for this socket
	if options.Tos != 0 {
		SetIpTypeOfService(s, options.Tos)
	}

	// Set the protocol-defined priority for this socket
	if options.Priority != 0 {
		SetSocketPriority(s, options.Priority)
	}

	// Set the socket to loopback fastpath if configured.
	if options.loopbackFastpath {
		TcpTuneLoopbackFastPath(s)
	}

	// Bind the socket to a device if applicable
	if options.BoundDevice != "" {
		err = BindToDevice(s, options.BoundDevice)
		if err != nil {
			goto setsockopt_error
		}
	}

	//  Set the socket buffer limits for the underlying socket.
	if options.sndbuf >= 0 {
		SetTcpSendBuffer(s, options.sndbuf)
	}
	if options.rcvbuf >= 0 {
		SetTcpReceiveBuffer(s, options.rcvbuf)
	}

	//  This option removes several delays caused by scheduling, interrupts and context switching.
	if options.busyPoll != 0 {
		TuneTcpBusyPoll(s, options.busyPoll)
	}
	return s, nil

setsockopt_error:
	closeErr := sys.Close(s)
	base.NoError(closeErr)
	return base.RetiredFd, err
}

// TcpSetsockoptInt stands for `setsockopt (s, level, optname, &value,
// sizeof (int))`.
func TcpSetsockoptInt(s base.Fd, level int, optname int, value int) error {
	return sys.SetsockoptInt(s, level, optname, value)
}
