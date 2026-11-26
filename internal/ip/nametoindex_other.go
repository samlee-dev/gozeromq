//go:build !linux

package ip

// nametoindex has no ioctl to make where SIOCGIFINDEX is not available:
// ok is false, and the caller reads the interface table.
func nametoindex(ifname string) (index uint32, ok bool) {
	return 0, false
}
