//go:build unix

package sys

import "golang.org/x/sys/unix"

// Fd is a file descriptor (a socket on Windows).
type Fd = int

// RetiredFd is the value of an Fd that is not open.
const RetiredFd Fd = -1

// Errno is an error number: the value of errno.
type Errno = unix.Errno

// Socket addresses.
type (
	Sockaddr      = unix.Sockaddr
	SockaddrInet4 = unix.SockaddrInet4
	SockaddrInet6 = unix.SockaddrInet6
	SockaddrUnix  = unix.SockaddrUnix
	IPMreq        = unix.IPMreq
	IPv6Mreq      = unix.IPv6Mreq
)

// Address families, socket types, levels and options.
const (
	AF_UNSPEC = unix.AF_UNSPEC
	AF_INET   = unix.AF_INET
	AF_INET6  = unix.AF_INET6
	AF_UNIX   = unix.AF_UNIX

	SOCK_STREAM = unix.SOCK_STREAM
	SOCK_DGRAM  = unix.SOCK_DGRAM

	SOL_SOCKET   = unix.SOL_SOCKET
	IPPROTO_IP   = unix.IPPROTO_IP
	IPPROTO_IPV6 = unix.IPPROTO_IPV6
	IPPROTO_TCP  = unix.IPPROTO_TCP
	IPPROTO_UDP  = unix.IPPROTO_UDP

	SO_ERROR     = unix.SO_ERROR
	SO_REUSEADDR = unix.SO_REUSEADDR
	SO_REUSEPORT = unix.SO_REUSEPORT
	SO_KEEPALIVE = unix.SO_KEEPALIVE
	SO_SNDBUF    = unix.SO_SNDBUF
	SO_RCVBUF    = unix.SO_RCVBUF

	TCP_NODELAY = unix.TCP_NODELAY

	IP_TOS              = unix.IP_TOS
	IP_MULTICAST_IF     = unix.IP_MULTICAST_IF
	IP_MULTICAST_TTL    = unix.IP_MULTICAST_TTL
	IP_MULTICAST_LOOP   = unix.IP_MULTICAST_LOOP
	IP_ADD_MEMBERSHIP   = unix.IP_ADD_MEMBERSHIP
	IPV6_V6ONLY         = unix.IPV6_V6ONLY
	IPV6_MULTICAST_IF   = unix.IPV6_MULTICAST_IF
	IPV6_MULTICAST_LOOP = unix.IPV6_MULTICAST_LOOP
	IPV6_JOIN_GROUP     = unix.IPV6_JOIN_GROUP
)

// IFNAMSIZ is the size of the name of a network interface, its
// terminating NUL included.
const IFNAMSIZ = 16

// FdSize is the size of the value of ZMQ_FD: a C int.
const FdSize = 4
