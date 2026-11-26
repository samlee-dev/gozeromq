package sys

import (
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Fd is a file descriptor: a SOCKET on Windows.
type Fd = windows.Handle

// RetiredFd is the value of an Fd that is not open: INVALID_SOCKET.
const RetiredFd Fd = windows.InvalidHandle

// Errno is an error number: the value of errno.
type Errno = syscall.Errno

// Socket addresses.
type (
	Sockaddr      = windows.Sockaddr
	SockaddrInet4 = windows.SockaddrInet4
	SockaddrInet6 = windows.SockaddrInet6
	SockaddrUnix  = windows.SockaddrUnix
	IPMreq        = windows.IPMreq
	IPv6Mreq      = windows.IPv6Mreq
)

// Address families, socket types, levels and options.
const (
	AF_UNSPEC = windows.AF_UNSPEC
	AF_INET   = windows.AF_INET
	AF_INET6  = windows.AF_INET6
	AF_UNIX   = windows.AF_UNIX

	SOCK_STREAM = windows.SOCK_STREAM
	SOCK_DGRAM  = windows.SOCK_DGRAM

	SOL_SOCKET   = windows.SOL_SOCKET
	IPPROTO_IP   = windows.IPPROTO_IP
	IPPROTO_IPV6 = windows.IPPROTO_IPV6
	IPPROTO_TCP  = windows.IPPROTO_TCP
	IPPROTO_UDP  = windows.IPPROTO_UDP

	SO_ERROR     = 0x1007
	SO_REUSEADDR = windows.SO_REUSEADDR
	SO_REUSEPORT = -1 // none on Windows
	SO_KEEPALIVE = windows.SO_KEEPALIVE
	SO_SNDBUF    = windows.SO_SNDBUF
	SO_RCVBUF    = windows.SO_RCVBUF
	SO_TYPE      = 0x1008

	TCP_NODELAY = windows.TCP_NODELAY

	IP_TOS              = windows.IP_TOS
	IP_MULTICAST_IF     = windows.IP_MULTICAST_IF
	IP_MULTICAST_TTL    = windows.IP_MULTICAST_TTL
	IP_MULTICAST_LOOP   = windows.IP_MULTICAST_LOOP
	IP_ADD_MEMBERSHIP   = windows.IP_ADD_MEMBERSHIP
	IPV6_V6ONLY         = windows.IPV6_V6ONLY
	IPV6_MULTICAST_IF   = windows.IPV6_MULTICAST_IF
	IPV6_MULTICAST_LOOP = windows.IPV6_MULTICAST_LOOP
	IPV6_JOIN_GROUP     = windows.IPV6_JOIN_GROUP
)

// IFNAMSIZ is the size of the name of a network interface, its
// terminating NUL included (none on Windows: it sizes the value of
// ZMQ_BINDTODEVICE).
const IFNAMSIZ = 16

// FdSize is the size of the value of ZMQ_FD: a SOCKET, pointer-sized.
const FdSize = int(unsafe.Sizeof(uintptr(0)))
