//go:build darwin || freebsd

package sys

import "golang.org/x/sys/unix"

// Peer credentials of a unix-domain socket (LOCAL_PEERCRED: user and
// group, no process).
const (
	HavePeerCred    = true
	HavePeerCredPid = false
)

// PeerCred returns the user and the first group of the peer of a connected
// unix-domain socket; pid is 0.
func PeerCred(fd Fd) (uid, gid uint32, pid int32, err error) {
	cred, err := unix.GetsockoptXucred(fd, unix.SOL_LOCAL, unix.LOCAL_PEERCRED)
	if err != nil {
		return 0, 0, 0, err
	}
	if cred.Ngroups > 0 {
		gid = cred.Groups[0]
	}
	return cred.Uid, gid, 0, nil
}
