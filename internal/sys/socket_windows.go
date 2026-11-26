package sys

import (
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// The Winsock functions golang.org/x/sys/windows does not wrap (accept
// returns EWINDOWS there), or wraps with overlapped I/O.
var (
	modws2_32          = windows.NewLazySystemDLL("ws2_32.dll")
	procAccept         = modws2_32.NewProc("accept")
	procRecv           = modws2_32.NewProc("recv")
	procSend           = modws2_32.NewProc("send")
	procIoctlsocket    = modws2_32.NewProc("ioctlsocket")
	procSelect         = modws2_32.NewProc("select")
	procWSAEventSelect = modws2_32.NewProc("WSAEventSelect")
)

// FIONBIO. (The functions that return an int return SOCKET_ERROR, -1, in
// the low 32 bits of the register: they are checked with int32 (r0) == -1.)
const fionbio = 0x8004667e

// Socket is socket (), the socket being non-inheritable.
func Socket(domain, typ, proto int) (Fd, error) {
	fd, err := windows.WSASocket(int32(domain), int32(typ), int32(proto), nil, 0,
		windows.WSA_FLAG_OVERLAPPED|windows.WSA_FLAG_NO_HANDLE_INHERIT)
	if err != nil {
		return RetiredFd, TranslateErrno(err)
	}
	return fd, nil
}

// Accept accepts a connection, the new socket being non-inheritable.
func Accept(fd Fd) (Fd, Sockaddr, error) {
	var rsa windows.RawSockaddrAny
	l := int32(unsafe.Sizeof(rsa))
	r0, _, e := syscall.SyscallN(procAccept.Addr(), uintptr(fd),
		uintptr(unsafe.Pointer(&rsa)), uintptr(unsafe.Pointer(&l)))
	nfd := Fd(r0)
	if nfd == RetiredFd {
		return RetiredFd, nil, TranslateErrno(e)
	}
	windows.SetHandleInformation(windows.Handle(nfd), windows.HANDLE_FLAG_INHERIT, 0)
	sa, err := rsa.Sockaddr()
	if err != nil {
		//  An address family x/sys does not know: the socket is still
		//  usable.
		sa = nil
	}
	return nfd, sa, nil
}

// Close is closesocket ().
func Close(fd Fd) error {
	return TranslateErrno(windows.Closesocket(fd))
}

// Recv is recv (fd, p, len (p), 0).
func Recv(fd Fd, p []byte) (int, error) {
	var b unsafe.Pointer
	if len(p) > 0 {
		b = unsafe.Pointer(&p[0])
	}
	r0, _, e := syscall.SyscallN(procRecv.Addr(), uintptr(fd), uintptr(b), uintptr(len(p)), 0)
	if int32(r0) == -1 {
		return -1, TranslateErrno(e)
	}
	return int(int32(r0)), nil
}

// Send is send (fd, p, len (p), 0).
func Send(fd Fd, p []byte) (int, error) {
	var b unsafe.Pointer
	if len(p) > 0 {
		b = unsafe.Pointer(&p[0])
	}
	r0, _, e := syscall.SyscallN(procSend.Addr(), uintptr(fd), uintptr(b), uintptr(len(p)), 0)
	if int32(r0) == -1 {
		return -1, TranslateErrno(e)
	}
	return int(int32(r0)), nil
}

func Bind(fd Fd, sa Sockaddr) error {
	return TranslateErrno(windows.Bind(fd, sa))
}

// Connect connects the socket; a non-blocking socket fails with
// EINPROGRESS while the connection is made (Winsock reports
// WSAEWOULDBLOCK).
func Connect(fd Fd, sa Sockaddr) error {
	err := windows.Connect(fd, sa)
	if e, ok := err.(syscall.Errno); ok && (e == wsaewouldblock || e == wsaeinprogress) {
		return EINPROGRESS
	}
	return TranslateErrno(err)
}

func Listen(fd Fd, backlog int) error {
	return TranslateErrno(windows.Listen(fd, backlog))
}

func Getsockname(fd Fd) (Sockaddr, error) {
	sa, err := windows.Getsockname(fd)
	return sa, TranslateErrno(err)
}

func Getpeername(fd Fd) (Sockaddr, error) {
	sa, err := windows.Getpeername(fd)
	return sa, TranslateErrno(err)
}

func GetsockoptInt(fd Fd, level, opt int) (int, error) {
	v, err := windows.GetsockoptInt(fd, level, opt)
	return v, TranslateErrno(err)
}

func SetsockoptInt(fd Fd, level, opt, value int) error {
	return TranslateErrno(windows.SetsockoptInt(fd, level, opt, value))
}

func SetsockoptInet4Addr(fd Fd, level, opt int, value [4]byte) error {
	return TranslateErrno(windows.SetsockoptInet4Addr(fd, level, opt, value))
}

func SetsockoptIPMreq(fd Fd, level, opt int, mreq *IPMreq) error {
	return TranslateErrno(windows.SetsockoptIPMreq(fd, level, opt, mreq))
}

// SetsockoptIPv6Mreq calls setsockopt () itself: the function of
// golang.org/x/sys/windows always fails (EWINDOWS).
func SetsockoptIPv6Mreq(fd Fd, level, opt int, mreq *IPv6Mreq) error {
	return TranslateErrno(windows.Setsockopt(fd, int32(level), int32(opt),
		(*byte)(unsafe.Pointer(mreq)), int32(unsafe.Sizeof(*mreq))))
}

func Sendto(fd Fd, p []byte, flags int, to Sockaddr) error {
	return TranslateErrno(windows.Sendto(fd, p, flags, to))
}

func Recvfrom(fd Fd, p []byte, flags int) (int, Sockaddr, error) {
	n, from, err := windows.Recvfrom(fd, p, flags)
	if err != nil {
		return -1, nil, TranslateErrno(err)
	}
	return n, from, nil
}

// SetNonblock sets the socket into non-blocking mode, or back:
// ioctlsocket (FIONBIO).
func SetNonblock(fd Fd, nonblocking bool) error {
	var arg uint32
	if nonblocking {
		arg = 1
	}
	r0, _, e := syscall.SyscallN(procIoctlsocket.Addr(), uintptr(fd), fionbio, uintptr(unsafe.Pointer(&arg)))
	if int32(r0) == -1 {
		return TranslateErrno(e)
	}
	return nil
}

// SocketFamily returns the address family of a socket, AF_UNSPEC if it
// cannot be found; a datagram socket is AF_INET, AF_INET6 is AF_INET.
// The select () poller groups its sockets by family: Winsock does not
// allow to mix sockets of different service providers in one call.
func SocketFamily(fd Fd) int {
	typ, err := windows.GetsockoptInt(fd, windows.SOL_SOCKET, SO_TYPE)
	if err != nil {
		return AF_UNSPEC
	}
	if typ == SOCK_DGRAM {
		return AF_INET
	}
	sa, err := windows.Getsockname(fd)
	if err != nil {
		//  An AF_UNIX socket that is not bound yet (a connecting ipc
		//  socket) has no name.
		return AF_UNSPEC
	}
	switch sa.(type) {
	case *windows.SockaddrInet4, *windows.SockaddrInet6:
		return AF_INET
	case *windows.SockaddrUnix:
		return AF_UNIX
	}
	return AF_UNSPEC
}

// Event objects for WSAEventSelect: network events and the functions.
const (
	FD_READ    = 1 << 0
	FD_WRITE   = 1 << 1
	FD_OOB     = 1 << 2
	FD_ACCEPT  = 1 << 3
	FD_CONNECT = 1 << 4
	FD_CLOSE   = 1 << 5
)

// WSAEventSelect associates the network events of the socket with the
// event object (0: none). It also makes the socket non-blocking.
func WSAEventSelect(fd Fd, event windows.Handle, networkEvents uint32) error {
	r0, _, e := syscall.SyscallN(procWSAEventSelect.Addr(), uintptr(fd), uintptr(event), uintptr(networkEvents))
	if int32(r0) == -1 {
		return TranslateErrno(e)
	}
	return nil
}

// StreamPair returns two connected stream sockets, the reader and the
// writer: Windows has no socketpair (), so this is a TCP connection over
// the loopback interface, on an ephemeral port.
func StreamPair() (r Fd, w Fd, err error) {
	listener, err := Socket(AF_INET, SOCK_STREAM, 0)
	if err != nil {
		return RetiredFd, RetiredFd, err
	}
	defer Close(listener)

	if err := SetsockoptInt(listener, SOL_SOCKET, SO_REUSEADDR, 1); err != nil {
		return RetiredFd, RetiredFd, err
	}
	SetsockoptInt(listener, IPPROTO_TCP, TCP_NODELAY, 1)

	addr := &SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}
	w, err = Socket(AF_INET, SOCK_STREAM, 0)
	if err != nil {
		return RetiredFd, RetiredFd, err
	}
	fail := func(err error) (Fd, Fd, error) {
		Close(w)
		return RetiredFd, RetiredFd, err
	}
	if err := Bind(listener, addr); err != nil {
		return fail(err)
	}
	sa, err := Getsockname(listener)
	if err != nil {
		return fail(err)
	}
	if err := Listen(listener, 1); err != nil {
		return fail(err)
	}
	if err := Connect(w, sa); err != nil {
		return fail(err)
	}
	SetsockoptInt(w, IPPROTO_TCP, TCP_NODELAY, 1)
	r, _, err = Accept(listener)
	if err != nil {
		return fail(err)
	}

	//  Send and receive a large chunk to work around TCP slow start on the
	//  first signals: 1M, to overload the default receive buffer.
	const dummySize = 1024 * 1024
	dummy := make([]byte, dummySize)
	stillToSend, stillToRecv := dummySize, dummySize
	for stillToSend > 0 || stillToRecv > 0 {
		if stillToSend > 0 {
			n, err := Send(w, dummy[dummySize-stillToSend:])
			if err != nil {
				Close(r)
				return fail(err)
			}
			stillToSend -= n
		}
		n, err := Recv(r, dummy[dummySize-stillToRecv:])
		if err != nil {
			Close(r)
			return fail(err)
		}
		stillToRecv -= n
	}
	return r, w, nil
}

var haveIPC = sync.OnceValue(func() bool {
	fd, err := Socket(AF_UNIX, SOCK_STREAM, 0)
	if err != nil {
		return false
	}
	Close(fd)
	return true
})

// HaveIPC tells whether the system has unix-domain sockets, which Windows
// has from Windows 10 1803 on (and Wine does not): a socket is opened
// once to find out.
func HaveIPC() bool {
	return haveIPC()
}
