// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"fmt"
	"runtime"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// Socket is a ZeroMQ socket. A Socket must not be used by several
// goroutines at the same time, but it may be passed from one goroutine to
// another.
//
// A Socket that is no longer referred to is closed by the garbage
// collector; call Close to close it sooner.
type Socket struct {
	soc    *core.SocketBase // nil once closed
	ctx    *Context         // nil once closed
	opened bool
	err    error // result of Close, or of a failed creation
}

// NewSocket creates a socket of type t in the default context.
func NewSocket(t Type) (soc *Socket, err error) {
	if defaultCtxErr != nil {
		return &Socket{}, defaultCtxErr
	}
	return defaultCtx.NewSocket(t)
}

// NewSocket creates a socket of type t in the context.
//
// On failure the socket returned is not nil, but closed.
func (c *Context) NewSocket(t Type) (soc *Socket, err error) {
	if !c.opened.Load() {
		return &Socket{}, ErrorContextClosed
	}
	var s *core.SocketBase
	for {
		s, err = zmq.ZmqSocket(c.ctx, int(t))
		if !interrupted(c, err) {
			break
		}
	}
	if err != nil {
		e := errget(err)
		return &Socket{err: e}, e
	}
	soc = &Socket{soc: s, ctx: c, opened: true}
	runtime.SetFinalizer(soc, (*Socket).Close)
	return soc, nil
}

// Close closes the socket. Messages not yet sent are handled according to
// the LINGER option. Calling Close again returns the result of the first
// call.
func (soc *Socket) Close() error {
	if soc.opened {
		soc.opened = false
		var err error
		for {
			err = zmq.ZmqClose(soc.soc)
			if !interrupted(soc.ctx, err) {
				break
			}
		}
		soc.err = errget(err)
		soc.soc = nil
		soc.ctx = nil
	}
	return soc.err
}

// Context returns the context the socket was created in. For a socket made
// by the package-level NewSocket, this is the default context.
func (soc *Socket) Context() (*Context, error) {
	if !soc.opened {
		return nil, ErrorSocketClosed
	}
	return soc.ctx, nil
}

// String describes the socket: its type, and its identity (routing id)
// when it has one, otherwise the address of the socket object.
func (soc Socket) String() string {
	s := &soc
	if !s.opened {
		return "Socket(CLOSED)"
	}
	t, err := s.getInt(base.ZMQ_TYPE)
	if err != nil {
		return fmt.Sprintf("Socket(%v)", err)
	}
	id, err := s.getString(base.ZMQ_IDENTITY, 256)
	if err == nil && id != "" {
		return fmt.Sprintf("Socket(%v,%q)", Type(t), id)
	}
	return fmt.Sprintf("Socket(%v,%p)", Type(t), s.soc)
}

// call runs f, again as long as it fails with EINTR and the context asks
// for it, and returns its error converted with errget.
func (soc *Socket) call(f func(*core.SocketBase) error) error {
	for {
		err := f(soc.soc)
		if !interrupted(soc.ctx, err) {
			return errget(err)
		}
	}
}

// Bind accepts incoming connections on endpoint, which is
// "transport://address": tcp, ipc, inproc, udp, ws, ...
// See zmq_bind and the manual page of each transport.
func (soc *Socket) Bind(endpoint string) error {
	if !soc.opened {
		return ErrorSocketClosed
	}
	return soc.call(func(s *core.SocketBase) error { return zmq.ZmqBind(s, endpoint) })
}

// Unbind stops accepting connections on an endpoint the socket was bound
// to. See zmq_unbind.
func (soc *Socket) Unbind(endpoint string) error {
	if !soc.opened {
		return ErrorSocketClosed
	}
	return soc.call(func(s *core.SocketBase) error { return zmq.ZmqUnbind(s, endpoint) })
}

// Connect connects the socket to endpoint, "transport://address". The
// connection is made in the background and re-established when lost. See
// zmq_connect.
func (soc *Socket) Connect(endpoint string) error {
	if !soc.opened {
		return ErrorSocketClosed
	}
	return soc.call(func(s *core.SocketBase) error { return zmq.ZmqConnect(s, endpoint) })
}

// Disconnect disconnects the socket from an endpoint it was connected to.
// See zmq_disconnect.
func (soc *Socket) Disconnect(endpoint string) error {
	if !soc.opened {
		return ErrorSocketClosed
	}
	return soc.call(func(s *core.SocketBase) error { return zmq.ZmqDisconnect(s, endpoint) })
}

// Monitor makes the socket report the events of the mask events on a PAIR
// socket bound to addr, which must be an inproc endpoint. Connect a PAIR
// socket to addr and read the events with RecvEvent. An empty addr stops
// monitoring. See zmq_socket_monitor.
func (soc *Socket) Monitor(addr string, events Event) error {
	if !soc.opened {
		return ErrorSocketClosed
	}
	var a *string
	if addr != "" {
		a = &addr
	}
	return soc.call(func(s *core.SocketBase) error { return zmq.ZmqSocketMonitor(s, a, int(events)) })
}
