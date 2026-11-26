//go:build !linux || gozmq_portable

package core

// Poller is the polling mechanism used by the I/O threads (see poller.go).
type Poller = Select

// PollerHandle identifies a file descriptor registered with a Poller.
type PollerHandle = SelectHandle

func NewPoller(ctx *ThreadCtx) *Poller {
	return NewSelect(ctx)
}

func PollerMaxFds() int {
	return SelectMaxFds()
}
