package sys

import "golang.org/x/sys/unix"

// Sigset is a sigset_t, the signal mask of zmq_ppoll.
type Sigset = unix.Sigset_t
