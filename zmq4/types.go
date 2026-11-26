// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
)

// Type is a socket type, given to NewSocket.
type Type int

// Socket types. See the zmq_socket manual page for their behaviour.
const (
	// PAIR connects exactly two sockets, both ways.
	PAIR = Type(base.ZMQ_PAIR)
	// PUB distributes messages to all subscribers.
	PUB = Type(base.ZMQ_PUB)
	// SUB receives the messages of publishers it subscribed to.
	SUB = Type(base.ZMQ_SUB)
	// REQ sends requests and receives replies, alternately.
	REQ = Type(base.ZMQ_REQ)
	// REP receives requests and sends replies, alternately.
	REP = Type(base.ZMQ_REP)
	// DEALER load-balances outgoing messages and fair-queues incoming ones.
	DEALER = Type(base.ZMQ_DEALER)
	// ROUTER routes messages to peers by their routing id.
	ROUTER = Type(base.ZMQ_ROUTER)
	// PULL receives the messages of a pipeline.
	PULL = Type(base.ZMQ_PULL)
	// PUSH sends the messages of a pipeline.
	PUSH = Type(base.ZMQ_PUSH)
	// XPUB is a PUB that also receives the subscriptions.
	XPUB = Type(base.ZMQ_XPUB)
	// XSUB is a SUB that sends its subscriptions as messages.
	XSUB = Type(base.ZMQ_XSUB)
	// STREAM exchanges raw data with peers that do not speak ZMTP.
	STREAM = Type(base.ZMQ_STREAM)
	// SERVER (DRAFT) answers CLIENT sockets, addressing them by routing id.
	SERVER = Type(base.ZMQ_SERVER)
	// CLIENT (DRAFT) talks to SERVER sockets.
	CLIENT = Type(base.ZMQ_CLIENT)
	// RADIO (DRAFT) publishes messages to groups.
	RADIO = Type(base.ZMQ_RADIO)
	// DISH (DRAFT) receives the messages of the groups it joined.
	DISH = Type(base.ZMQ_DISH)
	// GATHER (DRAFT) fair-queues messages from SCATTER sockets.
	GATHER = Type(base.ZMQ_GATHER)
	// SCATTER (DRAFT) load-balances messages to GATHER sockets.
	SCATTER = Type(base.ZMQ_SCATTER)
	// DGRAM (DRAFT) sends and receives UDP datagrams.
	DGRAM = Type(base.ZMQ_DGRAM)
)

var typeNames = [...]string{
	PAIR:    "PAIR",
	PUB:     "PUB",
	SUB:     "SUB",
	REQ:     "REQ",
	REP:     "REP",
	DEALER:  "DEALER",
	ROUTER:  "ROUTER",
	PULL:    "PULL",
	PUSH:    "PUSH",
	XPUB:    "XPUB",
	XSUB:    "XSUB",
	STREAM:  "STREAM",
	SERVER:  "SERVER",
	CLIENT:  "CLIENT",
	RADIO:   "RADIO",
	DISH:    "DISH",
	GATHER:  "GATHER",
	SCATTER: "SCATTER",
	DGRAM:   "DGRAM",
}

// String returns the name of the socket type, or "<INVALID>".
func (t Type) String() string {
	if t >= 0 && int(t) < len(typeNames) {
		return typeNames[t]
	}
	return "<INVALID>"
}

// Flag holds the flags of a send or receive call.
type Flag int

// Send and receive flags.
const (
	// DONTWAIT makes the call fail with EAGAIN instead of blocking.
	DONTWAIT = Flag(base.ZMQ_DONTWAIT)
	// SNDMORE marks a frame as followed by more frames of the same
	// message.
	SNDMORE = Flag(base.ZMQ_SNDMORE)
)

// String returns the names of the flags that are set, joined with "|", or
// "<NONE>".
func (f Flag) String() string {
	return bitNames(int(f), []bitName{
		{int(DONTWAIT), "DONTWAIT"},
		{int(SNDMORE), "SNDMORE"},
	})
}

// State is a set of poll events.
type State int

// Poll events.
const (
	// POLLIN: a message can be received without blocking.
	POLLIN = State(base.ZMQ_POLLIN)
	// POLLOUT: a message can be sent without blocking.
	POLLOUT = State(base.ZMQ_POLLOUT)
)

// String returns the names of the events that are set, joined with "|",
// or "<NONE>".
func (s State) String() string {
	return bitNames(int(s), []bitName{
		{int(POLLIN), "POLLIN"},
		{int(POLLOUT), "POLLOUT"},
	})
}

// Mechanism is a security mechanism.
type Mechanism int

// Security mechanisms. See zmq_null, zmq_plain, zmq_curve and zmq_gssapi.
const (
	// NULL: no security.
	NULL = Mechanism(base.ZMQ_NULL)
	// PLAIN: clear-text user name and password.
	PLAIN = Mechanism(base.ZMQ_PLAIN)
	// CURVE: CurveZMQ authentication and encryption.
	CURVE = Mechanism(base.ZMQ_CURVE)
	// GSSAPI: Kerberos; not available in this implementation.
	GSSAPI = Mechanism(base.ZMQ_GSSAPI)
)

// String returns the name of the mechanism, or "<INVALID>".
func (m Mechanism) String() string {
	switch m {
	case NULL:
		return "NULL"
	case PLAIN:
		return "PLAIN"
	case CURVE:
		return "CURVE"
	case GSSAPI:
		return "GSSAPI"
	}
	return "<INVALID>"
}

// Event is a set of socket monitor events (see Monitor and RecvEvent).
type Event int

// Socket monitor events. See zmq_socket_monitor.
const (
	// EVENT_CONNECTED: a connection to a remote peer was established.
	EVENT_CONNECTED = Event(base.ZMQ_EVENT_CONNECTED)
	// EVENT_CONNECT_DELAYED: a connect request failed and will be
	// retried.
	EVENT_CONNECT_DELAYED = Event(base.ZMQ_EVENT_CONNECT_DELAYED)
	// EVENT_CONNECT_RETRIED: a reconnection is being attempted; the value
	// is the reconnect interval in milliseconds.
	EVENT_CONNECT_RETRIED = Event(base.ZMQ_EVENT_CONNECT_RETRIED)
	// EVENT_LISTENING: the socket is bound and listening.
	EVENT_LISTENING = Event(base.ZMQ_EVENT_LISTENING)
	// EVENT_BIND_FAILED: the socket could not bind; the value is the
	// errno.
	EVENT_BIND_FAILED = Event(base.ZMQ_EVENT_BIND_FAILED)
	// EVENT_ACCEPTED: a connection from a remote peer was accepted.
	EVENT_ACCEPTED = Event(base.ZMQ_EVENT_ACCEPTED)
	// EVENT_ACCEPT_FAILED: a connection could not be accepted; the value
	// is the errno.
	EVENT_ACCEPT_FAILED = Event(base.ZMQ_EVENT_ACCEPT_FAILED)
	// EVENT_CLOSED: a connection's underlying descriptor was closed.
	EVENT_CLOSED = Event(base.ZMQ_EVENT_CLOSED)
	// EVENT_CLOSE_FAILED: a descriptor could not be released; the value
	// is the errno.
	EVENT_CLOSE_FAILED = Event(base.ZMQ_EVENT_CLOSE_FAILED)
	// EVENT_DISCONNECTED: a session was broken unexpectedly.
	EVENT_DISCONNECTED = Event(base.ZMQ_EVENT_DISCONNECTED)
	// EVENT_MONITOR_STOPPED: monitoring of the socket stopped.
	EVENT_MONITOR_STOPPED = Event(base.ZMQ_EVENT_MONITOR_STOPPED)
	// EVENT_HANDSHAKE_FAILED_NO_DETAIL: the security handshake failed for
	// an unspecified reason.
	EVENT_HANDSHAKE_FAILED_NO_DETAIL = Event(base.ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL)
	// EVENT_HANDSHAKE_SUCCEEDED: the security handshake succeeded.
	EVENT_HANDSHAKE_SUCCEEDED = Event(base.ZMQ_EVENT_HANDSHAKE_SUCCEEDED)
	// EVENT_HANDSHAKE_FAILED_PROTOCOL: the handshake failed because of a
	// protocol error; the value is the ZMTP error code.
	EVENT_HANDSHAKE_FAILED_PROTOCOL = Event(base.ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL)
	// EVENT_HANDSHAKE_FAILED_AUTH: the handshake failed because the
	// authentication was refused; the value is the ZAP status code.
	EVENT_HANDSHAKE_FAILED_AUTH = Event(base.ZMQ_EVENT_HANDSHAKE_FAILED_AUTH)
	// EVENT_ALL selects every event.
	EVENT_ALL = Event(base.ZMQ_EVENT_ALL)
)

var eventNames = []bitName{
	{int(EVENT_CONNECTED), "EVENT_CONNECTED"},
	{int(EVENT_CONNECT_DELAYED), "EVENT_CONNECT_DELAYED"},
	{int(EVENT_CONNECT_RETRIED), "EVENT_CONNECT_RETRIED"},
	{int(EVENT_LISTENING), "EVENT_LISTENING"},
	{int(EVENT_BIND_FAILED), "EVENT_BIND_FAILED"},
	{int(EVENT_ACCEPTED), "EVENT_ACCEPTED"},
	{int(EVENT_ACCEPT_FAILED), "EVENT_ACCEPT_FAILED"},
	{int(EVENT_CLOSED), "EVENT_CLOSED"},
	{int(EVENT_CLOSE_FAILED), "EVENT_CLOSE_FAILED"},
	{int(EVENT_DISCONNECTED), "EVENT_DISCONNECTED"},
	{int(EVENT_MONITOR_STOPPED), "EVENT_MONITOR_STOPPED"},
	{int(EVENT_HANDSHAKE_FAILED_NO_DETAIL), "EVENT_HANDSHAKE_FAILED_NO_DETAIL"},
	{int(EVENT_HANDSHAKE_SUCCEEDED), "EVENT_HANDSHAKE_SUCCEEDED"},
	{int(EVENT_HANDSHAKE_FAILED_PROTOCOL), "EVENT_HANDSHAKE_FAILED_PROTOCOL"},
	{int(EVENT_HANDSHAKE_FAILED_AUTH), "EVENT_HANDSHAKE_FAILED_AUTH"},
}

// String returns "EVENT_ALL" for EVENT_ALL, otherwise the names of the
// events that are set, joined with "|", or "<NONE>".
func (e Event) String() string {
	if e == EVENT_ALL {
		return "EVENT_ALL"
	}
	return bitNames(int(e), eventNames)
}

// RouterNotifyOption is the value of the ROUTER_NOTIFY socket option
// (DRAFT): a combination of NotifyConnect and NotifyDisconnect.
type RouterNotifyOption int

// Values of the ROUTER_NOTIFY option (DRAFT).
const (
	// NotifyConnect: deliver an empty message when a peer connects.
	NotifyConnect = RouterNotifyOption(base.ZMQ_NOTIFY_CONNECT)
	// NotifyDisconnect: deliver an empty message when a peer disconnects.
	NotifyDisconnect = RouterNotifyOption(base.ZMQ_NOTIFY_DISCONNECT)
)

// Default values of context options.
const (
	// MaxSocketsDflt is the default maximum number of sockets in a
	// context.
	MaxSocketsDflt = int(base.ZMQ_MAX_SOCKETS_DFLT)
	// IoThreadsDflt is the default number of I/O threads of a context.
	IoThreadsDflt = int(base.ZMQ_IO_THREADS_DFLT)
)

// CURVE_ALLOW_ANY, given to AuthCurveAdd as a public key, lets any CURVE
// client connect to the domain.
const CURVE_ALLOW_ANY = "*"

type bitName struct {
	bit  int
	name string
}

// bitNames joins with "|" the names of the bits of v found in names, in
// the order of names; "<NONE>" when there are none.
func bitNames(v int, names []bitName) string {
	var parts []string
	for _, n := range names {
		if v&n.bit != 0 {
			parts = append(parts, n.name)
		}
	}
	if len(parts) == 0 {
		return "<NONE>"
	}
	return strings.Join(parts, "|")
}
