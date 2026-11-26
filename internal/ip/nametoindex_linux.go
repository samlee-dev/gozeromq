package ip

import (
	"strings"

	"golang.org/x/sys/unix"
)

// nametoindex does what the libc if_nametoindex does: one SIOCGIFINDEX
// ioctl on a datagram socket. ok is false when that could not be done (no
// socket available), and the caller then reads the interface table.
func nametoindex(ifname string) (index uint32, ok bool) {
	if ifname == "" || len(ifname) >= unix.IFNAMSIZ || strings.IndexByte(ifname, 0) != -1 {
		return 0, true
	}
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return 0, false
	}
	defer unix.Close(fd)
	ifr, err := unix.NewIfreq(ifname)
	if err != nil {
		return 0, true
	}
	switch err := unix.IoctlIfreq(fd, unix.SIOCGIFINDEX, ifr); err {
	case nil:
		return ifr.Uint32(), true
	case unix.ENODEV:
		return 0, true
	default:
		return 0, false
	}
}
