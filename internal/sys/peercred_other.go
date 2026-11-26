//go:build !linux && !darwin && !freebsd

package sys

// The peer credentials of a unix-domain socket are not available.
const (
	HavePeerCred    = false
	HavePeerCredPid = false
)

// PeerCred fails with ENOTSUP.
func PeerCred(fd Fd) (uid, gid uint32, pid int32, err error) {
	return 0, 0, 0, ENOTSUP
}
