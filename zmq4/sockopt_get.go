// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"time"

	"github.com/samlee-dev/gozeromq/internal/base"
)

// Socket option getters (zmq_getsockopt). Every getter returns the zero
// value of its result together with ErrorSocketClosed on a closed socket,
// and the zero value with an Errno when the option cannot be read, for
// example EINVAL for an option the socket type does not have.

// Buffer sizes used to read string options.
const (
	identityBufSize = 256  // routing id: at most 255 bytes
	stringBufSize   = 1024 // endpoints, names, domains, ...
	z85KeyBufSize   = 41   // 40 Z85 characters and a terminating zero
)

// Integer options.

// GetType returns ZMQ_TYPE, the type of the socket.
func (soc *Socket) GetType() (Type, error) {
	v, err := soc.getInt(base.ZMQ_TYPE)
	return Type(v), err
}

// GetSndhwm returns ZMQ_SNDHWM, the high water mark for outbound messages:
// the maximum number of messages queued for each peer.
func (soc *Socket) GetSndhwm() (int, error) { return soc.getInt(base.ZMQ_SNDHWM) }

// GetRcvhwm returns ZMQ_RCVHWM, the high water mark for inbound messages.
func (soc *Socket) GetRcvhwm() (int, error) { return soc.getInt(base.ZMQ_RCVHWM) }

// GetRate returns ZMQ_RATE, the maximum send or receive data rate of
// multicast transports, in kilobits per second.
func (soc *Socket) GetRate() (int, error) { return soc.getInt(base.ZMQ_RATE) }

// GetSndbuf returns ZMQ_SNDBUF, the kernel transmit buffer size of the
// underlying sockets in bytes (-1: operating system default).
func (soc *Socket) GetSndbuf() (int, error) { return soc.getInt(base.ZMQ_SNDBUF) }

// GetRcvbuf returns ZMQ_RCVBUF, the kernel receive buffer size of the
// underlying sockets in bytes (-1: operating system default).
func (soc *Socket) GetRcvbuf() (int, error) { return soc.getInt(base.ZMQ_RCVBUF) }

// GetBacklog returns ZMQ_BACKLOG, the maximum length of the queue of
// pending connections.
func (soc *Socket) GetBacklog() (int, error) { return soc.getInt(base.ZMQ_BACKLOG) }

// GetMulticastHops returns ZMQ_MULTICAST_HOPS, the time-to-live of
// outbound multicast packets.
func (soc *Socket) GetMulticastHops() (int, error) { return soc.getInt(base.ZMQ_MULTICAST_HOPS) }

// GetTcpKeepalive returns ZMQ_TCP_KEEPALIVE: -1 (operating system
// default), 0 (SO_KEEPALIVE off) or 1 (on).
func (soc *Socket) GetTcpKeepalive() (int, error) { return soc.getInt(base.ZMQ_TCP_KEEPALIVE) }

// GetTcpKeepaliveIdle returns ZMQ_TCP_KEEPALIVE_IDLE, the TCP keep-alive
// idle time in seconds (-1: operating system default).
func (soc *Socket) GetTcpKeepaliveIdle() (int, error) {
	return soc.getInt(base.ZMQ_TCP_KEEPALIVE_IDLE)
}

// GetTcpKeepaliveCnt returns ZMQ_TCP_KEEPALIVE_CNT, the number of
// unanswered keep-alive probes before a connection is dropped (-1:
// operating system default).
func (soc *Socket) GetTcpKeepaliveCnt() (int, error) {
	return soc.getInt(base.ZMQ_TCP_KEEPALIVE_CNT)
}

// GetTcpKeepaliveIntvl returns ZMQ_TCP_KEEPALIVE_INTVL, the interval
// between keep-alive probes in seconds (-1: operating system default).
func (soc *Socket) GetTcpKeepaliveIntvl() (int, error) {
	return soc.getInt(base.ZMQ_TCP_KEEPALIVE_INTVL)
}

// GetPlainServer returns ZMQ_PLAIN_SERVER: 1 when the socket acts as a
// PLAIN server.
func (soc *Socket) GetPlainServer() (int, error) { return soc.getInt(base.ZMQ_PLAIN_SERVER) }

// GetTos returns ZMQ_TOS, the IP type-of-service of outgoing packets.
func (soc *Socket) GetTos() (int, error) { return soc.getInt(base.ZMQ_TOS) }

// GetInvertMatching returns ZMQ_INVERT_MATCHING: when 1, PUB/XPUB send to
// subscribers whose subscriptions do not match and SUB/XSUB receive the
// messages that do not match their subscriptions.
func (soc *Socket) GetInvertMatching() (int, error) {
	return soc.getInt(base.ZMQ_INVERT_MATCHING)
}

// GetMulticastMaxtpdu returns ZMQ_MULTICAST_MAXTPDU, the maximum transport
// data unit size of multicast packets in bytes.
func (soc *Socket) GetMulticastMaxtpdu() (int, error) {
	return soc.getInt(base.ZMQ_MULTICAST_MAXTPDU)
}

// Getusefd returns ZMQ_USE_FD, the pre-allocated file descriptor the
// socket uses for its next bind (-1: none).
func (soc *Socket) Getusefd() (int, error) { return soc.getInt(base.ZMQ_USE_FD) }

// GetEvents returns ZMQ_EVENTS: POLLIN when at least one message can be
// received without blocking, POLLOUT when one can be sent without blocking.
func (soc *Socket) GetEvents() (State, error) {
	v, err := soc.getInt(base.ZMQ_EVENTS)
	return State(v), err
}

// GetMechanism returns ZMQ_MECHANISM, the security mechanism of the socket.
func (soc *Socket) GetMechanism() (Mechanism, error) {
	v, err := soc.getInt(base.ZMQ_MECHANISM)
	return Mechanism(v), err
}

// 64-bit options.

// GetAffinity returns ZMQ_AFFINITY, the bit mask of the I/O threads that
// handle the connections made after it was set.
func (soc *Socket) GetAffinity() (uint64, error) { return soc.getUint64(base.ZMQ_AFFINITY) }

// GetMaxmsgsize returns ZMQ_MAXMSGSIZE, the largest inbound message
// accepted, in bytes; a peer sending a larger one is disconnected (-1: no
// limit).
func (soc *Socket) GetMaxmsgsize() (int64, error) { return soc.getInt64(base.ZMQ_MAXMSGSIZE) }

// GetVmciBufferSize returns ZMQ_VMCI_BUFFER_SIZE, the buffer size of VMCI
// connections.
func (soc *Socket) GetVmciBufferSize() (uint64, error) {
	return soc.getUint64(base.ZMQ_VMCI_BUFFER_SIZE)
}

// GetVmciBufferMinSize returns ZMQ_VMCI_BUFFER_MIN_SIZE, the minimum buffer
// size of VMCI connections.
func (soc *Socket) GetVmciBufferMinSize() (uint64, error) {
	return soc.getUint64(base.ZMQ_VMCI_BUFFER_MIN_SIZE)
}

// GetVmciBufferMaxSize returns ZMQ_VMCI_BUFFER_MAX_SIZE, the maximum buffer
// size of VMCI connections.
func (soc *Socket) GetVmciBufferMaxSize() (uint64, error) {
	return soc.getUint64(base.ZMQ_VMCI_BUFFER_MAX_SIZE)
}

// Boolean options.

// GetRcvmore returns ZMQ_RCVMORE: true when the last frame received is
// followed by more frames of the same message.
func (soc *Socket) GetRcvmore() (bool, error) { return soc.getBool(base.ZMQ_RCVMORE) }

// GetIpv6 returns ZMQ_IPV6: true when the socket uses IPv6 as well as IPv4.
func (soc *Socket) GetIpv6() (bool, error) { return soc.getBool(base.ZMQ_IPV6) }

// GetImmediate returns ZMQ_IMMEDIATE: true when messages are queued only
// to completed connections.
func (soc *Socket) GetImmediate() (bool, error) { return soc.getBool(base.ZMQ_IMMEDIATE) }

// GetGssapiServer returns ZMQ_GSSAPI_SERVER. GSSAPI is not available in
// this implementation: the result is always an EINVAL error.
func (soc *Socket) GetGssapiServer() (bool, error) { return soc.getBool(base.ZMQ_GSSAPI_SERVER) }

// GetGssapiPlaintext returns ZMQ_GSSAPI_PLAINTEXT. GSSAPI is not available
// in this implementation: the result is always an EINVAL error.
func (soc *Socket) GetGssapiPlaintext() (bool, error) {
	return soc.getBool(base.ZMQ_GSSAPI_PLAINTEXT)
}

// GetThreadSafe returns ZMQ_THREAD_SAFE: true for the socket types that
// may be used from several threads at once (the DRAFT types).
func (soc *Socket) GetThreadSafe() (bool, error) { return soc.getBool(base.ZMQ_THREAD_SAFE) }

// Duration options. A value read as time.Duration(-1) means infinite.

// GetRecoveryIvl returns ZMQ_RECOVERY_IVL, how long a multicast receiver
// can be absent before it cannot recover lost data.
func (soc *Socket) GetRecoveryIvl() (time.Duration, error) {
	return soc.getMs(base.ZMQ_RECOVERY_IVL)
}

// GetLinger returns ZMQ_LINGER, how long pending outbound messages are
// kept after Close; time.Duration(-1) means until they are sent.
func (soc *Socket) GetLinger() (time.Duration, error) { return soc.getMsInf(base.ZMQ_LINGER) }

// GetReconnectIvl returns ZMQ_RECONNECT_IVL, the initial delay before
// reconnecting a lost connection; time.Duration(-1) means no reconnection.
func (soc *Socket) GetReconnectIvl() (time.Duration, error) {
	return soc.getMsInf(base.ZMQ_RECONNECT_IVL)
}

// GetReconnectIvlMax returns ZMQ_RECONNECT_IVL_MAX, the upper bound of the
// exponentially growing reconnection delay (0: no growth).
func (soc *Socket) GetReconnectIvlMax() (time.Duration, error) {
	return soc.getMs(base.ZMQ_RECONNECT_IVL_MAX)
}

// GetRcvtimeo returns ZMQ_RCVTIMEO, how long a receive blocks before it
// fails with EAGAIN; time.Duration(-1) means forever.
func (soc *Socket) GetRcvtimeo() (time.Duration, error) { return soc.getMsInf(base.ZMQ_RCVTIMEO) }

// GetSndtimeo returns ZMQ_SNDTIMEO, how long a send blocks before it fails
// with EAGAIN; time.Duration(-1) means forever.
func (soc *Socket) GetSndtimeo() (time.Duration, error) { return soc.getMsInf(base.ZMQ_SNDTIMEO) }

// GetHandshakeIvl returns ZMQ_HANDSHAKE_IVL, the maximum time allowed for
// the security handshake of a new connection (0: no limit).
func (soc *Socket) GetHandshakeIvl() (time.Duration, error) {
	return soc.getMs(base.ZMQ_HANDSHAKE_IVL)
}

// GetConnectTimeout returns ZMQ_CONNECT_TIMEOUT, how long a TCP connect may
// take before it is abandoned (0: operating system default).
func (soc *Socket) GetConnectTimeout() (time.Duration, error) {
	return soc.getMs(base.ZMQ_CONNECT_TIMEOUT)
}

// GetTcpMaxrt returns ZMQ_TCP_MAXRT, the maximum TCP retransmission time
// (0: operating system default).
func (soc *Socket) GetTcpMaxrt() (time.Duration, error) { return soc.getMs(base.ZMQ_TCP_MAXRT) }

// GetVmciConnectTimeout returns ZMQ_VMCI_CONNECT_TIMEOUT, the connection
// time-out of VMCI sockets.
func (soc *Socket) GetVmciConnectTimeout() (time.Duration, error) {
	return soc.getMs(base.ZMQ_VMCI_CONNECT_TIMEOUT)
}

// String options.

// GetIdentity returns ZMQ_IDENTITY (ZMQ_ROUTING_ID), the routing id of the
// socket as seen by ROUTER peers.
func (soc *Socket) GetIdentity() (string, error) {
	return soc.getString(base.ZMQ_IDENTITY, identityBufSize)
}

// GetLastEndpoint returns ZMQ_LAST_ENDPOINT, the endpoint of the last
// successful Bind or Connect, with any wildcard port resolved.
func (soc *Socket) GetLastEndpoint() (string, error) {
	return soc.getString(base.ZMQ_LAST_ENDPOINT, stringBufSize)
}

// GetPlainUsername returns ZMQ_PLAIN_USERNAME, the user name a PLAIN client
// sends.
func (soc *Socket) GetPlainUsername() (string, error) {
	return soc.getString(base.ZMQ_PLAIN_USERNAME, stringBufSize)
}

// GetPlainPassword returns ZMQ_PLAIN_PASSWORD, the password a PLAIN client
// sends.
func (soc *Socket) GetPlainPassword() (string, error) {
	return soc.getString(base.ZMQ_PLAIN_PASSWORD, stringBufSize)
}

// GetZapDomain returns ZMQ_ZAP_DOMAIN, the authentication domain of the
// socket.
func (soc *Socket) GetZapDomain() (string, error) {
	return soc.getString(base.ZMQ_ZAP_DOMAIN, stringBufSize)
}

// GetGssapiPrincipal returns ZMQ_GSSAPI_PRINCIPAL. GSSAPI is not available
// in this implementation: the result is always an EINVAL error.
func (soc *Socket) GetGssapiPrincipal() (string, error) {
	return soc.getString(base.ZMQ_GSSAPI_PRINCIPAL, stringBufSize)
}

// GetGssapiServicePrincipal returns ZMQ_GSSAPI_SERVICE_PRINCIPAL. GSSAPI is
// not available in this implementation: the result is always an EINVAL
// error.
func (soc *Socket) GetGssapiServicePrincipal() (string, error) {
	return soc.getString(base.ZMQ_GSSAPI_SERVICE_PRINCIPAL, stringBufSize)
}

// GetSocksProxy returns ZMQ_SOCKS_PROXY, the address of the SOCKS5 proxy
// used for TCP connections ("" when none).
func (soc *Socket) GetSocksProxy() (string, error) {
	return soc.getString(base.ZMQ_SOCKS_PROXY, stringBufSize)
}

// CURVE keys: the Raw getters return the 32-byte binary key, the Z85
// getters its 40-character Z85 text.

// GetCurvePublickeyRaw returns ZMQ_CURVE_PUBLICKEY, the long-term public
// key of the socket, as 32 bytes.
func (soc *Socket) GetCurvePublickeyRaw() (string, error) {
	return soc.getKeyRaw(base.ZMQ_CURVE_PUBLICKEY)
}

// GetCurvePublickeykeyZ85 returns ZMQ_CURVE_PUBLICKEY, the long-term public
// key of the socket, in Z85 (the doubled "key" in the name is kept for
// compatibility).
func (soc *Socket) GetCurvePublickeykeyZ85() (string, error) {
	return soc.getString(base.ZMQ_CURVE_PUBLICKEY, z85KeyBufSize)
}

// GetCurveSecretkeyRaw returns ZMQ_CURVE_SECRETKEY, the long-term secret
// key of the socket, as 32 bytes.
func (soc *Socket) GetCurveSecretkeyRaw() (string, error) {
	return soc.getKeyRaw(base.ZMQ_CURVE_SECRETKEY)
}

// GetCurveSecretkeyZ85 returns ZMQ_CURVE_SECRETKEY, the long-term secret
// key of the socket, in Z85.
func (soc *Socket) GetCurveSecretkeyZ85() (string, error) {
	return soc.getString(base.ZMQ_CURVE_SECRETKEY, z85KeyBufSize)
}

// GetCurveServerkeyRaw returns ZMQ_CURVE_SERVERKEY, the public key of the
// server a CURVE client connects to, as 32 bytes.
func (soc *Socket) GetCurveServerkeyRaw() (string, error) {
	return soc.getKeyRaw(base.ZMQ_CURVE_SERVERKEY)
}

// GetCurveServerkeyZ85 returns ZMQ_CURVE_SERVERKEY, the public key of the
// server a CURVE client connects to, in Z85.
func (soc *Socket) GetCurveServerkeyZ85() (string, error) {
	return soc.getString(base.ZMQ_CURVE_SERVERKEY, z85KeyBufSize)
}
