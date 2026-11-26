package ip

import (
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// ipcAddressSunPathSize is the size of sun_path in struct sockaddr_un.
const ipcAddressSunPathSize = 108

// IpcAddress is the address of a UNIX domain socket (ipc transport).
//
// It is kept as the address family and the path. The path is in the form
// golang.org/x/sys/unix uses in sys.SockaddrUnix.Name: the leading NUL of
// an abstract socket name is written '@', and the length of the string
// stands for the address length.
type IpcAddress struct {
	//  Address family: AF_UNIX once set, 0 otherwise.
	sunFamily int
	//  Socket path.
	sunPath string
}

func (ia *IpcAddress) CtorIpcAddress() {
	ia.sunFamily = 0
	ia.sunPath = ""
}

func NewIpcAddress() *IpcAddress {
	ia := &IpcAddress{}
	ia.CtorIpcAddress()
	return ia
}

// CtorIpcAddressFromSockaddr initializes the address from a socket address;
// anything but an AF_UNIX address leaves it empty.
func (ia *IpcAddress) CtorIpcAddressFromSockaddr(sa sys.Sockaddr) {
	base.ZmqAssert(sa != nil)

	ia.sunFamily = 0
	ia.sunPath = ""
	if base.SockaddrFamily(sa) == sys.AF_UNIX {
		ia.sunFamily = sys.AF_UNIX
		ia.sunPath = sa.(*sys.SockaddrUnix).Name
		//  golang.org/x/sys/unix gives "@" for an all-zero sun_path (the
		//  address of an unnamed socket): that is the empty path.
		if ia.sunPath == "@" {
			ia.sunPath = ""
		}
	}
}

func NewIpcAddressFromSockaddr(sa sys.Sockaddr) *IpcAddress {
	ia := &IpcAddress{}
	ia.CtorIpcAddressFromSockaddr(sa)
	return ia
}

func (ia *IpcAddress) Delete() {
}

// Resolve sets up the address for UNIX domain transport.
func (ia *IpcAddress) Resolve(path string) error {
	pathLen := len(path)
	if pathLen >= ipcAddressSunPathSize {
		return sys.ENAMETOOLONG
	}
	if strings.HasPrefix(path, "@") && pathLen == 1 {
		return base.EINVAL
	}

	ia.sunFamily = sys.AF_UNIX
	ia.sunPath = path
	/* Abstract sockets start with '\0' */
	//  (The '@' is kept here: golang.org/x/sys/unix turns it into the
	//  leading NUL, and leaves the terminating NUL out of the length of the
	//  address, when the address is handed over to the kernel.)

	return nil
}

// ToString is the opposite to Resolve.
func (ia *IpcAddress) ToString(addr *string) int {
	if ia.sunFamily != sys.AF_UNIX {
		*addr = ""
		return -1
	}

	const prefix = "ipc://"
	buf := prefix
	srcPos := ia.sunPath
	//  Abstract socket with a non-empty name.
	if len(srcPos) > 1 && srcPos[0] == '@' {
		buf += "@"
		srcPos = srcPos[1:]
	}
	// according to http://man7.org/linux/man-pages/man7/sys.7.html, NOTES
	// section, address.sun_path might not always be null-terminated; therefore,
	// we calculate the length based of addrlen
	srcLen := strings.IndexByte(srcPos, 0)
	if srcLen == -1 {
		srcLen = len(srcPos)
	}
	*addr = buf + srcPos[:srcLen]
	return 0
}

// Addr returns the address as a socket address. A new object is returned by
// each call (golang.org/x/sys/unix writes into the socket addresses it is
// given).
func (ia *IpcAddress) Addr() sys.Sockaddr {
	return &sys.SockaddrUnix{Name: ia.sunPath}
}
