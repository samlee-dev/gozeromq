// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// openSockets returns the engine sockets of the arguments, nil for a nil
// argument, or ErrorSocketClosed when a required one is nil or one is
// closed. required tells, per argument, whether it may be nil.
func openSockets(socks []*Socket, required []bool) ([]*core.SocketBase, error) {
	out := make([]*core.SocketBase, len(socks))
	for i, s := range socks {
		if s == nil {
			if required[i] {
				return nil, ErrorSocketClosed
			}
			continue
		}
		if !s.opened {
			return nil, ErrorSocketClosed
		}
		out[i] = s.soc
	}
	return out, nil
}

// Proxy connects frontend and backend, two open sockets: the messages
// received on either are sent on the other. If capture is not nil, every
// message is also sent on it. Proxy runs until the context of the sockets
// is terminated, and then returns ETERM. See zmq_proxy.
func Proxy(frontend, backend, capture *Socket) error {
	s, err := openSockets([]*Socket{frontend, backend, capture}, []bool{true, true, false})
	if err != nil {
		return err
	}
	for {
		err := zmq.ZmqProxy(s[0], s[1], s[2])
		if !interrupted(frontend.ctx, err) {
			return errget(err)
		}
	}
}

// ProxySteerable is Proxy with a control socket, which may be nil. On it,
// the commands PAUSE, RESUME and TERMINATE pause, resume and end the
// proxy; ProxySteerable returns nil when it is ended by TERMINATE. See
// zmq_proxy_steerable.
func ProxySteerable(frontend, backend, capture, control *Socket) error {
	s, err := openSockets([]*Socket{frontend, backend, capture, control}, []bool{true, true, false, false})
	if err != nil {
		return err
	}
	for {
		err := zmq.ZmqProxySteerable(s[0], s[1], s[2], s[3])
		if !interrupted(frontend.ctx, err) {
			return errget(err)
		}
	}
}
