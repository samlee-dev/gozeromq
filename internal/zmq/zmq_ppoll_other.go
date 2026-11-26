//go:build !linux

package zmq

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// ZmqPpoll fails with ENOTSUP: it is only implemented on Linux
// (zmq_ppoll_linux.go).
func ZmqPpoll(items []ZmqPollitem, timeout int, sigmask *sys.Sigset) (int, error) {
	return -1, base.ENOTSUP
}
