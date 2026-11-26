// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// The DRAFT API: the DRAFT socket types are with the others (types.go),
// and Send and SendBytes take the message options below.

// OptRoutingId is a message option (DRAFT): given to Send or SendBytes, the
// routing id of the peer a SERVER socket sends to; given to RecvWithOpts or
// RecvBytesWithOpts, it asks for the routing id of the peer the message
// came from.
type OptRoutingId uint32

// OptGroup is a message option (DRAFT): given to Send or SendBytes, the
// group a RADIO socket publishes to; given to RecvWithOpts or
// RecvBytesWithOpts, it asks for the group of the message.
type OptGroup string

// RecvBytesWithOpts receives one frame (DRAFT) and returns, for each of
// options (OptRoutingId or OptGroup, whose values are ignored), the
// corresponding property of the message, in the same order. For an empty
// frame the properties are not read and the slots stay nil. An option of
// another type gives the error ErrorNotImplemented42.
func (soc *Socket) RecvBytesWithOpts(flags Flag, options ...interface{}) ([]byte, []interface{}, error) {
	opts := make([]interface{}, len(options))
	if !soc.opened {
		return []byte{}, opts, ErrorSocketClosed
	}
	msg, err := soc.recvMsg(flags)
	defer freeMsg(msg)
	if err != nil {
		return []byte{}, opts, err
	}
	if zmq.ZmqMsgSize(msg) == 0 {
		return []byte{}, opts, nil
	}
	for i, o := range options {
		switch o.(type) {
		case OptRoutingId:
			opts[i] = OptRoutingId(zmq.ZmqMsgRoutingId(msg))
		case OptGroup:
			opts[i] = OptGroup(zmq.ZmqMsgGroup(msg))
		default:
			return []byte{}, opts, ErrorNotImplemented42
		}
	}
	return takeData(msg), opts, nil
}

// RecvWithOpts is RecvBytesWithOpts with the data as a string (DRAFT).
func (soc *Socket) RecvWithOpts(flags Flag, options ...interface{}) (string, []interface{}, error) {
	b, opts, err := soc.RecvBytesWithOpts(flags, options...)
	return string(b), opts, err
}

// Join makes a DISH socket receive the messages of group (DRAFT). Other
// socket types give ENOTSUP.
func (soc *Socket) Join(group string) error {
	return soc.call(func(s *core.SocketBase) error { return zmq.ZmqJoin(s, group) })
}

// Leave makes a DISH socket stop receiving the messages of group (DRAFT).
func (soc *Socket) Leave(group string) error {
	return soc.call(func(s *core.SocketBase) error { return zmq.ZmqLeave(s, group) })
}

// SetRouterNotify sets ZMQ_ROUTER_NOTIFY (DRAFT): whether a ROUTER socket
// delivers an empty message from a peer when it connects (NotifyConnect)
// and/or disconnects (NotifyDisconnect).
func (soc *Socket) SetRouterNotify(value RouterNotifyOption) error {
	return soc.setInt(base.ZMQ_ROUTER_NOTIFY, int(value))
}

// GetRouterNotify returns ZMQ_ROUTER_NOTIFY (DRAFT); see SetRouterNotify.
func (soc *Socket) GetRouterNotify() (RouterNotifyOption, error) {
	v, err := soc.getInt(base.ZMQ_ROUTER_NOTIFY)
	return RouterNotifyOption(v), err
}

// SetHelloMsg sets ZMQ_HELLO_MSG (DRAFT): a message sent to each new peer
// when it connects. An empty value removes it.
func (soc *Socket) SetHelloMsg(value string) error {
	return soc.setStringOrNull(base.ZMQ_HELLO_MSG, value)
}

// SetDisconnectMsg sets ZMQ_DISCONNECT_MSG (DRAFT): a message the socket
// receives when a peer disconnects. An empty value removes it.
func (soc *Socket) SetDisconnectMsg(value string) error {
	return soc.setStringOrNull(base.ZMQ_DISCONNECT_MSG, value)
}

// SetHiccupMsg sets ZMQ_HICCUP_MSG (DRAFT): a message the socket receives
// when a connection it made is interrupted. An empty value removes it.
func (soc *Socket) SetHiccupMsg(value string) error {
	return soc.setStringOrNull(base.ZMQ_HICCUP_MSG, value)
}
