package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"

	"golang.org/x/sys/windows"
)

// On Windows select () ignores its first argument.
const selectTracksMaxFd = false

// selectFamilyOf is the family of a socket, the key of its select () call
// (AF_INET6 is AF_INET: Windows handles them together). A socket whose family cannot be found gets one call of its
// own family, AF_UNSPEC.
func selectFamilyOf(fd base.Fd) int {
	return sys.SocketFamily(fd)
}

func selectFdFits(fd base.Fd) bool {
	return true
}

// waitWsaEvents waits for the sockets of all the families: select () does
// not allow to mix descriptors from different service providers (it seems
// to work for AF_INET and AF_INET6, but fails for AF_INET and VMCI), so
// the sockets are associated with WSA events and the loop waits for those,
// then uses select () on each family to find out what actually changed.
// WSAWaitForMultipleEvents cannot be used alone: it does not support more
// than 64 events. Returns false when the timeout expired.
func (s *Select) waitWsaEvents(timeout int) bool {
	var events [4]windows.Handle
	for i := range events {
		ev, err := windows.CreateEvent(nil, 1, 0, nil)
		base.NoError(err)
		events[i] = ev
	}
	defer func() {
		for _, ev := range events {
			windows.CloseHandle(ev)
		}
	}()

	for _, fe := range s.familyEntries {
		for _, entry := range fe.fdEntries {
			fd := entry.fd
			if fd == base.RetiredFd {
				continue
			}
			read := fe.fdsSet.read.IsSet(fd)
			write := fe.fdsSet.write.IsSet(fd)
			var err error
			switch {
			case read && write:
				err = sys.WSAEventSelect(fd, events[3],
					sys.FD_READ|sys.FD_ACCEPT|sys.FD_CLOSE|sys.FD_WRITE|sys.FD_CONNECT)
			case read:
				err = sys.WSAEventSelect(fd, events[0], sys.FD_READ|sys.FD_ACCEPT|sys.FD_CLOSE)
			case write:
				err = sys.WSAEventSelect(fd, events[1], sys.FD_WRITE|sys.FD_CONNECT)
			default:
				//  Cancel the association with the events of the previous
				//  wait, which are closed.
				err = sys.WSAEventSelect(fd, 0, 0)
			}
			base.NoError(err)
		}
	}

	wait := uint32(windows.INFINITE)
	if timeout >= 0 {
		wait = uint32(timeout)
	}
	rc, err := windows.WaitForMultipleObjects(events[:], false, wait)
	base.ZmqAssert(rc != windows.WAIT_FAILED)
	base.NoError(err)
	return rc != uint32(windows.WAIT_TIMEOUT)
}
