//go:build linux && !gozmq_portable

package core

// Poller is the polling mechanism used by the I/O threads (see poller.go).
type Poller = Epoll

// PollerHandle identifies a file descriptor registered with a Poller.
type PollerHandle = EpollHandle

func NewPoller(ctx *ThreadCtx) *Poller {
	return NewEpoll(ctx)
}

func PollerMaxFds() int {
	return EpollMaxFds()
}
