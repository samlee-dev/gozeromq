//go:build linux && !gozmq_portable

package base

import (
	"encoding/binary"

	"golang.org/x/sys/unix"
)

// The eventfd flavor of the signaler descriptors: one eventfd, both the
// reader and the writer, whose counter is the number of signals.

func makeFdpair() (r, w Fd, err error) {
	fd, err := unix.Eventfd(0, unix.EFD_CLOEXEC|unix.EFD_NONBLOCK)
	if err != nil {
		return RetiredFd, RetiredFd, err
	}
	return fd, fd, nil
}

func closeFdpair(r, w Fd) {
	err := unix.Close(r)
	NoError(err)
}

// writeFd sends n signals.
func (s *Signaler) writeFd(n uint64) {
	var inc [8]byte
	binary.NativeEndian.PutUint64(inc[:], n)
	sz, err := unix.Write(s.w, inc[:])
	ErrnoAssert(sz == len(inc), err)
}

// readFd receives a signal; fails with EAGAIN if there is none.
func (s *Signaler) readFd() error {
	var buf [8]byte
	sz, err := unix.Read(s.fd, buf[:])
	if sz == -1 || err != nil {
		ErrnoAssert(err == EAGAIN, err)
		return EAGAIN
	}
	ErrnoAssert(sz == len(buf), err)
	dummy := binary.NativeEndian.Uint64(buf[:])

	//  If we accidentally grabbed the next signal(s) along with the current
	//  one, return it back to the eventfd object.
	if dummy > 1 {
		s.writeFd(dummy - 1)
		return nil
	}

	ZmqAssert(dummy == 1)
	return nil
}
