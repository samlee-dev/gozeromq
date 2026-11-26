//go:build unix && (!linux || gozmq_portable)

package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// On Unix all the descriptors are in one select () call, which is given the
// largest one.
const selectTracksMaxFd = true

func selectFamilyOf(fd base.Fd) int {
	return 0
}

func selectFdFits(fd base.Fd) bool {
	return fd >= 0 && fd < sys.FD_SETSIZE
}

// waitWsaEvents is never called: there is one family.
func (s *Select) waitWsaEvents(timeout int) (wsaEvents, bool) {
	panic("unreachable")
}

type wsaEvents struct{}

func (e *wsaEvents) close() {}
