//go:build !linux || gozmq_portable

package base

import "github.com/samlee-dev/gozeromq/internal/sys"

// The socket pair flavor of the signaler descriptors: two connected stream
// sockets, one byte per signal (socketpair () on Unix, a loopback TCP
// connection on Windows: sys.StreamPair). Both are non-blocking.

func makeFdpair() (r, w Fd, err error) {
	r, w, err = sys.StreamPair()
	if err != nil {
		return RetiredFd, RetiredFd, err
	}
	UnblockSocket(w)
	UnblockSocket(r)
	return r, w, nil
}

func closeFdpair(r, w Fd) {
	err := sys.Close(w)
	NoError(err)
	err = sys.Close(r)
	NoError(err)
}

// writeFd sends n signals: n bytes.
func (s *Signaler) writeFd(n uint64) {
	var dummy [64]byte
	for n > 0 {
		chunk := dummy[:min(n, uint64(len(dummy)))]
		nbytes, err := sys.Send(s.w, chunk)
		if err == EINTR {
			continue
		}
		ErrnoAssert(err == nil && nbytes > 0, err)
		n -= uint64(nbytes)
	}
}

// readFd receives a signal, one byte; fails with EAGAIN if there is none.
func (s *Signaler) readFd() error {
	var dummy [1]byte
	nbytes, err := sys.Recv(s.fd, dummy[:])
	if err != nil {
		if err == EAGAIN || err == EWOULDBLOCK || err == EINTR {
			return EAGAIN
		}
		ErrnoAssert(false, err)
	}
	ZmqAssert(nbytes == len(dummy))
	ZmqAssert(dummy[0] == 0)
	return nil
}
