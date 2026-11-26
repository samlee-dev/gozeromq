//go:build !linux

package sys

// Sigset stands for a sigset_t, the signal mask of zmq_ppoll, which is
// only implemented on Linux (it fails with ENOTSUP elsewhere).
type Sigset struct{}
