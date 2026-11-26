package core

import (
	"runtime"

	"github.com/samlee-dev/gozeromq/internal/base"
)

// The polling mechanism used by the I/O threads is chosen at build time:
//
//   - epoll on Linux (epoll_linux.go, poller_epoll.go);
//   - select () everywhere else (select.go, poller_select.go): the other
//     Unix systems and Windows.
//
// Building with the tag gozmq_portable selects select () on Linux too, so
// that the portable flavor can be tested there (with the socket pair
// signaler, see base.Signaler).
//
// Each flavor defines Poller, PollerHandle, NewPoller and PollerMaxFds.

// waitYield is the part of the event loop the pollers share: a goroutine
// woken by the events just handled (a socket blocked in recv, through its
// mailbox) is queued on the I/O thread's P, and a blocking wait in the
// kernel keeps the P: the woken goroutine would wait until the runtime
// takes the P back. So after a wake-up (base.Wakeups changed), look for
// events without blocking, and yield only if there are none, before
// blocking. Yielding while events are pending (a busy stream) costs
// throughput.
type waitYield struct {
	wakeups uint64
	//  Waits for events: timeout in milliseconds, -1 for no limit.
	wait func(timeout int) (int, error)
}

func (y *waitYield) init(wait func(timeout int) (int, error)) {
	y.wakeups = base.Wakeups.Load()
	y.wait = wait
}

// waitEvents waits for events, timeout in milliseconds, -1 for no limit,
// and returns what the wait function returned.
func (y *waitYield) waitEvents(timeout int) (int, error) {
	if w := base.Wakeups.Load(); w != y.wakeups {
		y.wakeups = w
		n, err := y.wait(0)
		if n != 0 || err != nil || timeout == 0 {
			return n, err
		}
		runtime.Gosched()
	}
	return y.wait(timeout)
}
