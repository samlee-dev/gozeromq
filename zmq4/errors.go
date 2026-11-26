// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"errors"
	"syscall"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// Errno is an error number reported by ZeroMQ: a system errno value or one
// of the ZeroMQ specific numbers (EFSM, ENOCOMPATPROTO, ETERM, EMTHREAD).
// Every failure of a ZeroMQ operation is returned as an Errno.
type Errno uintptr

// Error returns the message for the error number, the same text as
// Error(int(e)).
func (e Errno) Error() string {
	return base.ErrnoToString(int(e))
}

// Error returns the message for the error number e.
func Error(e int) string {
	return zmq.ZmqStrerror(e)
}

// AsErrno returns the error number held by err: err itself when it is an
// Errno, the same number when it is a syscall.Errno, and 0 for any other
// error, nil included.
func AsErrno(err error) Errno {
	switch e := err.(type) {
	case Errno:
		return e
	case syscall.Errno:
		return Errno(e)
	}
	return 0
}

// Error numbers that can be returned as an Errno. The values are those of
// the platform. Other numbers (EAGAIN, EINVAL, EINTR, ...) are reported
// too and can be compared with Errno(syscall.EAGAIN) and the like.
const (
	// The address is already in use.
	EADDRINUSE = Errno(base.EADDRINUSE)
	// The address is not available on this machine.
	EADDRNOTAVAIL = Errno(base.EADDRNOTAVAIL)
	// The address family is not supported.
	EAFNOSUPPORT = Errno(base.EAFNOSUPPORT)
	// The connection was aborted.
	ECONNABORTED = Errno(base.ECONNABORTED)
	// The connection was refused.
	ECONNREFUSED = Errno(base.ECONNREFUSED)
	// The connection was reset by the peer.
	ECONNRESET = Errno(base.ECONNRESET)
	// The host is unreachable, or a message was sent to a peer that is
	// not (or no longer) connected.
	EHOSTUNREACH = Errno(base.EHOSTUNREACH)
	// The operation is in progress.
	EINPROGRESS = Errno(base.EINPROGRESS)
	// The message is too long.
	EMSGSIZE = Errno(base.EMSGSIZE)
	// The network is down.
	ENETDOWN = Errno(base.ENETDOWN)
	// The connection was dropped by the network.
	ENETRESET = Errno(base.ENETRESET)
	// The network is unreachable.
	ENETUNREACH = Errno(base.ENETUNREACH)
	// No buffer space is available.
	ENOBUFS = Errno(base.ENOBUFS)
	// The socket is not connected.
	ENOTCONN = Errno(base.ENOTCONN)
	// The object is not a socket.
	ENOTSOCK = Errno(base.ENOTSOCK)
	// The operation is not supported.
	ENOTSUP = Errno(base.ENOTSUP)
	// The protocol is not supported.
	EPROTONOSUPPORT = Errno(base.EPROTONOSUPPORT)
	// The operation timed out.
	ETIMEDOUT = Errno(base.ETIMEDOUT)
	// The operation cannot be done in the current state of the socket
	// (for example two sends in a row on a REQ socket).
	EFSM = Errno(base.EFSM)
	// The transport protocol cannot be used with the socket type.
	ENOCOMPATPROTO = Errno(base.ENOCOMPATPROTO)
	// The context of the socket was terminated.
	ETERM = Errno(base.ETERM)
	// No I/O thread is available.
	EMTHREAD = Errno(base.EMTHREAD)
)

// Errors detected by this package itself. Compare them with ==.
var (
	// ErrorContextClosed is returned when a terminated context is used.
	ErrorContextClosed = errors.New("Context is closed")
	// ErrorSocketClosed is returned when a closed socket is used.
	ErrorSocketClosed = errors.New("Socket is closed")
	// ErrorMoreExpected is returned by RecvEvent when an event lacks its
	// second frame.
	ErrorMoreExpected = errors.New("More expected")
	// ErrorNoSocket is returned by a Poller asked for an item it does not
	// have.
	ErrorNoSocket = errors.New("No such socket")
	// ErrorNotImplemented405 is kept for compatibility; this package
	// never returns it.
	ErrorNotImplemented405 = errors.New("Not implemented, requires 0MQ version 4.0.5")
	// ErrorNotImplemented41 is kept for compatibility; this package never
	// returns it.
	ErrorNotImplemented41 = errors.New("Not implemented, requires 0MQ version 4.1")
	// ErrorNotImplemented42 is returned by RecvBytesWithOpts and
	// RecvWithOpts for an option they do not know.
	ErrorNotImplemented42 = errors.New("Not implemented, requires 0MQ version 4.2")
	// ErrorNotImplemented42draft is kept for compatibility; this package
	// never returns it.
	ErrorNotImplemented42draft = errors.New("Not implemented, requires 0MQ version 4.2 with drafts enabled")
	// ErrorNotImplemented43 is kept for compatibility; this package never
	// returns it.
	ErrorNotImplemented43 = errors.New("Not implemented, requires 0MQ version 4.3")
	// ErrorNotImplemented433 is kept for compatibility; this package
	// never returns it.
	ErrorNotImplemented433 = errors.New("Not implemented, requires 0MQ version 4.3.3")
	// ErrorNotImplemented435 is kept for compatibility; this package
	// never returns it.
	ErrorNotImplemented435 = errors.New("Not implemented, requires 0MQ version 4.3.5")
	// ErrorNotImplementedWindows is returned on Windows by the thread
	// scheduling options of a context.
	ErrorNotImplementedWindows = errors.New("Not implemented on Windows")
)

// errget converts an error of the engine into the error returned to the
// caller: nil stays nil, anything else becomes an Errno.
func errget(err error) error {
	if err == nil {
		return nil
	}
	return Errno(base.ErrnoOf(err))
}

// interrupted tells whether a call that failed with err must be made
// again: it failed with EINTR and the context asks for a retry. ctx may be
// nil.
func interrupted(ctx *Context, err error) bool {
	return err == base.EINTR && ctx != nil && ctx.retryEINTR.Load()
}
