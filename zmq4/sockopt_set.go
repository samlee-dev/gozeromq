// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"time"

	"github.com/samlee-dev/gozeromq/internal/base"
)

// Socket option setters (zmq_setsockopt). Every setter returns
// ErrorSocketClosed on a closed socket and an Errno when the option is
// rejected, for example EINVAL for an option the socket type does not
// have or a value out of range. Integer values are truncated to 32 bits.
// Durations are sent in whole milliseconds; for the options that accept
// it, time.Duration(-1) means infinite.

// Integer options.

// SetSndhwm sets ZMQ_SNDHWM, the high water mark for outbound messages:
// the maximum number of messages queued for each peer (0: no limit).
func (soc *Socket) SetSndhwm(value int) error { return soc.setInt(base.ZMQ_SNDHWM, value) }

// SetRcvhwm sets ZMQ_RCVHWM, the high water mark for inbound messages
// (0: no limit).
func (soc *Socket) SetRcvhwm(value int) error { return soc.setInt(base.ZMQ_RCVHWM, value) }

// SetRate sets ZMQ_RATE, the maximum send or receive data rate of multicast
// transports, in kilobits per second.
func (soc *Socket) SetRate(value int) error { return soc.setInt(base.ZMQ_RATE, value) }

// SetSndbuf sets ZMQ_SNDBUF, the kernel transmit buffer size of the
// underlying sockets in bytes (-1: operating system default).
func (soc *Socket) SetSndbuf(value int) error { return soc.setInt(base.ZMQ_SNDBUF, value) }

// SetRcvbuf sets ZMQ_RCVBUF, the kernel receive buffer size of the
// underlying sockets in bytes (-1: operating system default).
func (soc *Socket) SetRcvbuf(value int) error { return soc.setInt(base.ZMQ_RCVBUF, value) }

// SetBacklog sets ZMQ_BACKLOG, the maximum length of the queue of pending
// connections.
func (soc *Socket) SetBacklog(value int) error { return soc.setInt(base.ZMQ_BACKLOG, value) }

// SetMulticastHops sets ZMQ_MULTICAST_HOPS, the time-to-live of outbound
// multicast packets.
func (soc *Socket) SetMulticastHops(value int) error {
	return soc.setInt(base.ZMQ_MULTICAST_HOPS, value)
}

// SetRouterMandatory sets ZMQ_ROUTER_MANDATORY: when 1, a ROUTER reports
// EHOSTUNREACH for a message it cannot route instead of dropping it.
func (soc *Socket) SetRouterMandatory(value int) error {
	return soc.setInt(base.ZMQ_ROUTER_MANDATORY, value)
}

// SetRouterRaw sets ZMQ_ROUTER_RAW: when 1, a ROUTER exchanges raw data
// without the ZMTP framing.
func (soc *Socket) SetRouterRaw(value int) error { return soc.setInt(base.ZMQ_ROUTER_RAW, value) }

// SetProbeRouter sets ZMQ_PROBE_ROUTER: when 1, the socket sends an empty
// message to a ROUTER peer when it connects.
func (soc *Socket) SetProbeRouter(value int) error {
	return soc.setInt(base.ZMQ_PROBE_ROUTER, value)
}

// SetXpubVerbose sets ZMQ_XPUB_VERBOSE: when 1, an XPUB passes on every
// subscription message, not only new ones.
func (soc *Socket) SetXpubVerbose(value int) error {
	return soc.setInt(base.ZMQ_XPUB_VERBOSE, value)
}

// SetXpubVerboser sets ZMQ_XPUB_VERBOSER: when 1, an XPUB passes on every
// subscription and unsubscription message.
func (soc *Socket) SetXpubVerboser(value int) error {
	return soc.setInt(base.ZMQ_XPUB_VERBOSER, value)
}

// SetXpubManual sets ZMQ_XPUB_MANUAL: when 1, subscriptions of an XPUB are
// handled by the application with SetSubscribe/SetUnsubscribe.
func (soc *Socket) SetXpubManual(value int) error {
	return soc.setInt(base.ZMQ_XPUB_MANUAL, value)
}

// SetReqCorrelate sets ZMQ_REQ_CORRELATE: when 1, a REQ socket tags its
// requests and only accepts the matching replies.
func (soc *Socket) SetReqCorrelate(value int) error {
	return soc.setInt(base.ZMQ_REQ_CORRELATE, value)
}

// SetReqRelaxed sets ZMQ_REQ_RELAXED: when 1, a REQ socket may send a new
// request without waiting for the reply to the previous one.
func (soc *Socket) SetReqRelaxed(value int) error {
	return soc.setInt(base.ZMQ_REQ_RELAXED, value)
}

// SetTcpKeepalive sets ZMQ_TCP_KEEPALIVE: -1 (operating system default),
// 0 (SO_KEEPALIVE off) or 1 (on).
func (soc *Socket) SetTcpKeepalive(value int) error {
	return soc.setInt(base.ZMQ_TCP_KEEPALIVE, value)
}

// SetTcpKeepaliveIdle sets ZMQ_TCP_KEEPALIVE_IDLE, the TCP keep-alive idle
// time in seconds (-1: operating system default).
func (soc *Socket) SetTcpKeepaliveIdle(value int) error {
	return soc.setInt(base.ZMQ_TCP_KEEPALIVE_IDLE, value)
}

// SetTcpKeepaliveCnt sets ZMQ_TCP_KEEPALIVE_CNT, the number of unanswered
// keep-alive probes before a connection is dropped (-1: operating system
// default).
func (soc *Socket) SetTcpKeepaliveCnt(value int) error {
	return soc.setInt(base.ZMQ_TCP_KEEPALIVE_CNT, value)
}

// SetTcpKeepaliveIntvl sets ZMQ_TCP_KEEPALIVE_INTVL, the interval between
// keep-alive probes in seconds (-1: operating system default).
func (soc *Socket) SetTcpKeepaliveIntvl(value int) error {
	return soc.setInt(base.ZMQ_TCP_KEEPALIVE_INTVL, value)
}

// SetPlainServer sets ZMQ_PLAIN_SERVER: 1 makes the socket a PLAIN server.
func (soc *Socket) SetPlainServer(value int) error {
	return soc.setInt(base.ZMQ_PLAIN_SERVER, value)
}

// SetCurveServer sets ZMQ_CURVE_SERVER: 1 makes the socket a CURVE server;
// it then needs its secret key (SetCurveSecretkey).
func (soc *Socket) SetCurveServer(value int) error {
	return soc.setInt(base.ZMQ_CURVE_SERVER, value)
}

// SetTos sets ZMQ_TOS, the IP type-of-service of outgoing packets.
func (soc *Socket) SetTos(value int) error { return soc.setInt(base.ZMQ_TOS, value) }

// SetStreamNotify sets ZMQ_STREAM_NOTIFY: when 1 (the default), a STREAM
// socket delivers an empty message when a peer connects or disconnects.
func (soc *Socket) SetStreamNotify(value int) error {
	return soc.setInt(base.ZMQ_STREAM_NOTIFY, value)
}

// SetInvertMatching sets ZMQ_INVERT_MATCHING: when 1, PUB/XPUB send to
// subscribers whose subscriptions do not match and SUB/XSUB receive the
// messages that do not match their subscriptions.
func (soc *Socket) SetInvertMatching(value int) error {
	return soc.setInt(base.ZMQ_INVERT_MATCHING, value)
}

// SetMulticastMaxtpdu sets ZMQ_MULTICAST_MAXTPDU, the maximum transport
// data unit size of multicast packets in bytes.
func (soc *Socket) SetMulticastMaxtpdu(value int) error {
	return soc.setInt(base.ZMQ_MULTICAST_MAXTPDU, value)
}

// SetUseFd sets ZMQ_USE_FD, a pre-allocated, already bound file descriptor
// that the next Bind uses instead of creating one (-1: none).
func (soc *Socket) SetUseFd(value int) error { return soc.setInt(base.ZMQ_USE_FD, value) }

// 64-bit options.

// SetAffinity sets ZMQ_AFFINITY, the bit mask of the I/O threads that
// handle the connections made from now on (0: any).
func (soc *Socket) SetAffinity(value uint64) error {
	return soc.setUint64(base.ZMQ_AFFINITY, value)
}

// SetMaxmsgsize sets ZMQ_MAXMSGSIZE, the largest inbound message accepted,
// in bytes; a peer sending a larger one is disconnected (-1: no limit).
func (soc *Socket) SetMaxmsgsize(value int64) error {
	return soc.setInt64(base.ZMQ_MAXMSGSIZE, value)
}

// SetVmciBufferSize sets ZMQ_VMCI_BUFFER_SIZE, the buffer size of VMCI
// connections.
func (soc *Socket) SetVmciBufferSize(value uint64) error {
	return soc.setUint64(base.ZMQ_VMCI_BUFFER_SIZE, value)
}

// SetVmciBufferMinSize sets ZMQ_VMCI_BUFFER_MIN_SIZE, the minimum buffer
// size of VMCI connections.
func (soc *Socket) SetVmciBufferMinSize(value uint64) error {
	return soc.setUint64(base.ZMQ_VMCI_BUFFER_MIN_SIZE, value)
}

// SetVmciBufferMaxSize sets ZMQ_VMCI_BUFFER_MAX_SIZE, the maximum buffer
// size of VMCI connections.
func (soc *Socket) SetVmciBufferMaxSize(value uint64) error {
	return soc.setUint64(base.ZMQ_VMCI_BUFFER_MAX_SIZE, value)
}

// Boolean options.

// SetIpv6 sets ZMQ_IPV6: true lets the socket use IPv6 as well as IPv4.
func (soc *Socket) SetIpv6(value bool) error { return soc.setBool(base.ZMQ_IPV6, value) }

// SetImmediate sets ZMQ_IMMEDIATE: true queues messages only to completed
// connections, so that sends block (or fail) while there are none.
func (soc *Socket) SetImmediate(value bool) error {
	return soc.setBool(base.ZMQ_IMMEDIATE, value)
}

// SetConflate sets ZMQ_CONFLATE: true keeps only the last message in the
// inbound and outbound queues (single-frame messages only).
func (soc *Socket) SetConflate(value bool) error { return soc.setBool(base.ZMQ_CONFLATE, value) }

// SetRouterHandover sets ZMQ_ROUTER_HANDOVER: true lets a new connection
// with a routing id already in use take it over from the old one.
func (soc *Socket) SetRouterHandover(value bool) error {
	return soc.setBool(base.ZMQ_ROUTER_HANDOVER, value)
}

// SetXpubNodrop sets ZMQ_XPUB_NODROP: true makes a PUB/XPUB fail with
// EAGAIN instead of dropping messages when a subscriber reaches its high
// water mark.
func (soc *Socket) SetXpubNodrop(value bool) error {
	return soc.setBool(base.ZMQ_XPUB_NODROP, value)
}

// SetGssapiServer sets ZMQ_GSSAPI_SERVER. GSSAPI is not available in this
// implementation: the result is always an EINVAL error.
func (soc *Socket) SetGssapiServer(value bool) error {
	return soc.setBool(base.ZMQ_GSSAPI_SERVER, value)
}

// SetGssapiPlaintext sets ZMQ_GSSAPI_PLAINTEXT. GSSAPI is not available in
// this implementation: the result is always an EINVAL error.
func (soc *Socket) SetGssapiPlaintext(value bool) error {
	return soc.setBool(base.ZMQ_GSSAPI_PLAINTEXT, value)
}

// Duration options.

// SetRecoveryIvl sets ZMQ_RECOVERY_IVL, how long a multicast receiver can
// be absent before it cannot recover lost data.
func (soc *Socket) SetRecoveryIvl(value time.Duration) error {
	return soc.setMs(base.ZMQ_RECOVERY_IVL, value)
}

// SetLinger sets ZMQ_LINGER, how long pending outbound messages are kept
// after Close; time.Duration(-1) means until they are sent, 0 discards
// them at once.
func (soc *Socket) SetLinger(value time.Duration) error {
	return soc.setMsInf(base.ZMQ_LINGER, value)
}

// SetReconnectIvl sets ZMQ_RECONNECT_IVL, the initial delay before
// reconnecting a lost connection; time.Duration(-1) disables reconnection.
func (soc *Socket) SetReconnectIvl(value time.Duration) error {
	return soc.setMsInf(base.ZMQ_RECONNECT_IVL, value)
}

// SetReconnectIvlMax sets ZMQ_RECONNECT_IVL_MAX, the upper bound of the
// reconnection delay, which doubles after each failed attempt (0: the
// delay stays at ZMQ_RECONNECT_IVL).
func (soc *Socket) SetReconnectIvlMax(value time.Duration) error {
	return soc.setMs(base.ZMQ_RECONNECT_IVL_MAX, value)
}

// SetRcvtimeo sets ZMQ_RCVTIMEO, how long a receive blocks before it fails
// with EAGAIN; time.Duration(-1) means forever, 0 means not at all.
func (soc *Socket) SetRcvtimeo(value time.Duration) error {
	return soc.setMsInf(base.ZMQ_RCVTIMEO, value)
}

// SetSndtimeo sets ZMQ_SNDTIMEO, how long a send blocks before it fails
// with EAGAIN; time.Duration(-1) means forever, 0 means not at all.
func (soc *Socket) SetSndtimeo(value time.Duration) error {
	return soc.setMsInf(base.ZMQ_SNDTIMEO, value)
}

// SetHandshakeIvl sets ZMQ_HANDSHAKE_IVL, the maximum time allowed for the
// security handshake of a new connection (0: no limit).
func (soc *Socket) SetHandshakeIvl(value time.Duration) error {
	return soc.setMs(base.ZMQ_HANDSHAKE_IVL, value)
}

// SetHeartbeatIvl sets ZMQ_HEARTBEAT_IVL, the interval between ZMTP PING
// heartbeats (0: no heartbeats).
func (soc *Socket) SetHeartbeatIvl(value time.Duration) error {
	return soc.setMs(base.ZMQ_HEARTBEAT_IVL, value)
}

// SetHeartbeatTtl sets ZMQ_HEARTBEAT_TTL, the time-to-live announced to the
// peer in heartbeats: it closes the connection when it receives nothing for
// that long. The value is kept with a resolution of 100 ms.
func (soc *Socket) SetHeartbeatTtl(value time.Duration) error {
	return soc.setMs(base.ZMQ_HEARTBEAT_TTL, value)
}

// SetHeartbeatTimeout sets ZMQ_HEARTBEAT_TIMEOUT, how long to wait for any
// traffic after a PING before the connection is closed.
func (soc *Socket) SetHeartbeatTimeout(value time.Duration) error {
	return soc.setMs(base.ZMQ_HEARTBEAT_TIMEOUT, value)
}

// SetConnectTimeout sets ZMQ_CONNECT_TIMEOUT, how long a TCP connect may
// take before it is abandoned (0: operating system default).
func (soc *Socket) SetConnectTimeout(value time.Duration) error {
	return soc.setMs(base.ZMQ_CONNECT_TIMEOUT, value)
}

// SetTcpMaxrt sets ZMQ_TCP_MAXRT, the maximum TCP retransmission time
// (0: operating system default).
func (soc *Socket) SetTcpMaxrt(value time.Duration) error {
	return soc.setMs(base.ZMQ_TCP_MAXRT, value)
}

// SetVmciConnectTimeout sets ZMQ_VMCI_CONNECT_TIMEOUT, the connection
// time-out of VMCI sockets.
func (soc *Socket) SetVmciConnectTimeout(value time.Duration) error {
	return soc.setMs(base.ZMQ_VMCI_CONNECT_TIMEOUT, value)
}

// String and binary options.

// SetSubscribe sets ZMQ_SUBSCRIBE: a SUB socket receives the messages that
// start with filter ("" subscribes to everything).
func (soc *Socket) SetSubscribe(filter string) error {
	return soc.setString(base.ZMQ_SUBSCRIBE, filter)
}

// SetUnsubscribe sets ZMQ_UNSUBSCRIBE: removes one earlier subscription to
// filter from a SUB socket.
func (soc *Socket) SetUnsubscribe(filter string) error {
	return soc.setString(base.ZMQ_UNSUBSCRIBE, filter)
}

// SetIdentity sets ZMQ_IDENTITY (ZMQ_ROUTING_ID), the routing id the
// socket presents to ROUTER peers: 1 to 255 bytes, not starting with a
// zero byte.
func (soc *Socket) SetIdentity(value string) error {
	return soc.setString(base.ZMQ_IDENTITY, value)
}

// SetTcpAcceptFilter sets ZMQ_TCP_ACCEPT_FILTER: adds an IP address or
// CIDR range from which incoming TCP connections are accepted. "" removes
// all filters.
func (soc *Socket) SetTcpAcceptFilter(filter string) error {
	return soc.setStringOrNull(base.ZMQ_TCP_ACCEPT_FILTER, filter)
}

// SetPlainUsername sets ZMQ_PLAIN_USERNAME, the user name a PLAIN client
// sends; it makes the socket a PLAIN client. "" clears it.
func (soc *Socket) SetPlainUsername(username string) error {
	return soc.setStringOrNull(base.ZMQ_PLAIN_USERNAME, username)
}

// SetPlainPassword sets ZMQ_PLAIN_PASSWORD, the password a PLAIN client
// sends; it makes the socket a PLAIN client. "" clears it.
func (soc *Socket) SetPlainPassword(password string) error {
	return soc.setStringOrNull(base.ZMQ_PLAIN_PASSWORD, password)
}

// SetZapDomain sets ZMQ_ZAP_DOMAIN, the authentication domain of the
// socket, passed to the ZAP handler.
func (soc *Socket) SetZapDomain(domain string) error {
	return soc.setString(base.ZMQ_ZAP_DOMAIN, domain)
}

// SetConnectRid sets ZMQ_CONNECT_RID (ZMQ_CONNECT_ROUTING_ID), the routing
// id given to the peer of the next Connect of a ROUTER or STREAM socket.
// "" clears it.
func (soc *Socket) SetConnectRid(value string) error {
	return soc.setStringOrNull(base.ZMQ_CONNECT_RID, value)
}

// SetGssapiPrincipal sets ZMQ_GSSAPI_PRINCIPAL. GSSAPI is not available in
// this implementation: the result is always an EINVAL error.
func (soc *Socket) SetGssapiPrincipal(value string) error {
	return soc.setString(base.ZMQ_GSSAPI_PRINCIPAL, value)
}

// SetGssapiServicePrincipal sets ZMQ_GSSAPI_SERVICE_PRINCIPAL. GSSAPI is
// not available in this implementation: the result is always an EINVAL
// error.
func (soc *Socket) SetGssapiServicePrincipal(value string) error {
	return soc.setString(base.ZMQ_GSSAPI_SERVICE_PRINCIPAL, value)
}

// SetSocksProxy sets ZMQ_SOCKS_PROXY, the address of a SOCKS5 proxy used
// for TCP connections. "" removes it.
func (soc *Socket) SetSocksProxy(value string) error {
	return soc.setStringOrNull(base.ZMQ_SOCKS_PROXY, value)
}

// SetXpubWelcomeMsg sets ZMQ_XPUB_WELCOME_MSG, a message an XPUB sends to
// each new subscriber. "" removes it.
func (soc *Socket) SetXpubWelcomeMsg(value string) error {
	return soc.setStringOrNull(base.ZMQ_XPUB_WELCOME_MSG, value)
}

// CURVE keys. A key is either 32 bytes of binary data or its 40-character
// Z85 text; any other length is rejected with EINVAL.

// SetCurvePublickey sets ZMQ_CURVE_PUBLICKEY, the long-term public key of
// a CURVE client.
func (soc *Socket) SetCurvePublickey(key string) error {
	return soc.setString(base.ZMQ_CURVE_PUBLICKEY, key)
}

// SetCurveSecretkey sets ZMQ_CURVE_SECRETKEY, the long-term secret key of
// a CURVE client or server.
func (soc *Socket) SetCurveSecretkey(key string) error {
	return soc.setString(base.ZMQ_CURVE_SECRETKEY, key)
}

// SetCurveServerkey sets ZMQ_CURVE_SERVERKEY, the public key of the server
// a CURVE client connects to; it makes the socket a CURVE client.
func (soc *Socket) SetCurveServerkey(key string) error {
	return soc.setString(base.ZMQ_CURVE_SERVERKEY, key)
}
