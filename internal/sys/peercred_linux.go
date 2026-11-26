package sys

import "golang.org/x/sys/unix"

// Peer credentials of a unix-domain socket (SO_PEERCRED: user, group and
// process).
const (
	HavePeerCred    = true
	HavePeerCredPid = true
)

// PeerCred returns the user, group and process of the peer of a connected
// unix-domain socket.
func PeerCred(fd Fd) (uid, gid uint32, pid int32, err error) {
	cred, err := unix.GetsockoptUcred(fd, unix.SOL_SOCKET, unix.SO_PEERCRED)
	if err != nil {
		return 0, 0, 0, err
	}
	return cred.Uid, cred.Gid, cred.Pid, nil
}
