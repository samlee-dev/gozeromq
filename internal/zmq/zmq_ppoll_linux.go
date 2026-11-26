package zmq

// zmq_ppoll, on Linux (the system call is made directly, see ppoll).
// Elsewhere it fails with ENOTSUP (zmq_ppoll_other.go).

import (
	"encoding/binary"
	"time"
	"unsafe"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"

	"golang.org/x/sys/unix"
)

// return values of 0 or -1 should be returned from zmq_poll; return value 1 means items passed checks
//
// zmqPollCheckItems sleeps for timeout milliseconds when items is empty.
func zmqPollCheckItems(items []ZmqPollitem, timeout int) (int, error) {
	nitems := len(items)

	if nitems == 0 {
		if timeout == 0 {
			return 0, nil
		}
		//  Sleep for timeout milliseconds (usleep). Not interrupted, see
		//  pollRetryingEINTR.
		useconds := uint32(timeout * 1000)
		time.Sleep(time.Duration(useconds) * time.Microsecond)
		return 0, nil
	}
	return 1, nil
}

// zmqPollSelectFds holds the equivalent of the three fd_sets of select ()
// (input, output and errors), given and returned. There is no fd_set here
// (see ZmqPpoll): the sets are an array of pollfd, with one element per file
// descriptor. Its events tell which of the sets asked for the descriptor
// is in; once ppoll () has returned, its revents tell which of the sets
// returned it is in.
type zmqPollSelectFds struct {
	pollset []unix.PollFd

	//  Index in pollset of each file descriptor.
	index map[base.Fd]int
}

// The events of poll () that make select () report a file descriptor in
// each of its three sets: POLLIN_SET, POLLOUT_SET and POLLEX_SET in
// fs/select.c of Linux. The first constant of each pair holds the events
// that are asked for, the second one the events that are looked at: poll ()
// reports POLLERR and POLLHUP whether they are asked for or not.
const (
	zmqPollSelectInEvents  = unix.POLLIN | unix.EPOLLRDNORM | unix.EPOLLRDBAND
	zmqPollSelectInSet     = zmqPollSelectInEvents | unix.POLLHUP | unix.POLLERR
	zmqPollSelectOutEvents = unix.POLLOUT | unix.EPOLLWRNORM | unix.EPOLLWRBAND
	zmqPollSelectOutSet    = zmqPollSelectOutEvents | unix.POLLERR
	zmqPollSelectErrEvents = unix.POLLPRI
	zmqPollSelectErrSet    = zmqPollSelectErrEvents
)

// zmqPollFdSet stands for FD_SET (fd, set), set being the input, output or
// error set asked for in fds that events (zmqPollSelectInEvents,
// zmqPollSelectOutEvents or zmqPollSelectErrEvents) names.
func zmqPollFdSet(fd base.Fd, fds *zmqPollSelectFds, events int16) {
	i, found := fds.index[fd]
	if !found {
		i = len(fds.pollset)
		fds.index[fd] = i
		fds.pollset = append(fds.pollset, unix.PollFd{Fd: int32(fd)})
	}
	fds.pollset[i].Events |= events
}

// zmqPollFdIsset stands for FD_ISSET (fd, set), set being the returned
// input, output or error set of fds: events and set are zmqPollSelectInEvents and
// zmqPollSelectInSet, or the constants of one of the other two sets.
func zmqPollFdIsset(fd base.Fd, fds *zmqPollSelectFds, events int16, set int16) bool {
	i, found := fds.index[fd]
	if !found {
		return false
	}
	return fds.pollset[i].Events&events != 0 && fds.pollset[i].Revents&set != 0
}

func zmqPollBuildSelectFds(items []ZmqPollitem) (zmqPollSelectFds, error) {
	nitems := len(items)

	//  The array of pollfd has no FD_SETSIZE: nothing to ensure here.

	fds := zmqPollSelectFds{pollset: make([]unix.PollFd, 0, nitems), index: make(map[base.Fd]int, nitems)}

	//  Build the fd_sets for passing to select ().
	for i := 0; i != nitems; i++ {
		//  If the poll item is a 0MQ socket we are interested in input on the
		//  notification file descriptor retrieved by the ZMQ_FD socket option.
		if items[i].Socket != nil {
			var notifyFdBuf [core.FdSize]byte
			zmqFdSize := len(notifyFdBuf)
			if err := ZmqGetsockopt(items[i].Socket, base.ZMQ_FD, notifyFdBuf[:], &zmqFdSize); err != nil {
				return fds, err
			}
			notifyFd := core.GetFd(notifyFdBuf[:])
			if items[i].Events != 0 {
				zmqPollFdSet(notifyFd, &fds, zmqPollSelectInEvents)
			}
		} else {
			//  Else, the poll item is a raw file descriptor. Convert the poll item
			//  events to the appropriate fd_sets.
			if items[i].Events&base.ZMQ_POLLIN != 0 {
				zmqPollFdSet(items[i].Fd, &fds, zmqPollSelectInEvents)
			}
			if items[i].Events&base.ZMQ_POLLOUT != 0 {
				zmqPollFdSet(items[i].Fd, &fds, zmqPollSelectOutEvents)
			}
			if items[i].Events&base.ZMQ_POLLERR != 0 {
				zmqPollFdSet(items[i].Fd, &fds, zmqPollSelectErrEvents)
			}
		}
	}

	return fds, nil
}

// zmqPollSelectSetTimeout returns the timeout of the next wait of ZmqPpoll,
// nil to wait forever.
func zmqPollSelectSetTimeout(timeout int, firstPass bool, now uint64, end uint64, ts *unix.Timespec) *unix.Timespec {
	var ptimeout *unix.Timespec
	if firstPass {
		ts.Sec = 0
		ts.Nsec = 0
		ptimeout = ts
	} else if timeout < 0 {
		ptimeout = nil
	} else {
		*ts = unix.NsecToTimespec(int64(end-now) * 1000000)
		ptimeout = ts
	}
	return ptimeout
}

func zmqPollSelectCheckEvents(items []ZmqPollitem, fds *zmqPollSelectFds, nevents *int) error {
	nitems := len(items)

	//  Check for the events.
	for i := 0; i != nitems; i++ {
		items[i].Revents = 0

		//  The poll item is a 0MQ socket. Retrieve pending events
		//  using the ZMQ_EVENTS socket option.
		if items[i].Socket != nil {
			var zmqEventsBuf [4]byte
			zmqEventsSize := len(zmqEventsBuf)
			if err := ZmqGetsockopt(items[i].Socket, base.ZMQ_EVENTS, zmqEventsBuf[:], &zmqEventsSize); err != nil {
				return err
			}
			zmqEvents := binary.NativeEndian.Uint32(zmqEventsBuf[:])
			if items[i].Events&base.ZMQ_POLLOUT != 0 && zmqEvents&base.ZMQ_POLLOUT != 0 {
				items[i].Revents |= base.ZMQ_POLLOUT
			}
			if items[i].Events&base.ZMQ_POLLIN != 0 && zmqEvents&base.ZMQ_POLLIN != 0 {
				items[i].Revents |= base.ZMQ_POLLIN
			}
		} else {
			//  Else, the poll item is a raw file descriptor, simply convert
			//  the events to zmq_pollitem_t-style format.
			if zmqPollFdIsset(items[i].Fd, fds, zmqPollSelectInEvents, zmqPollSelectInSet) {
				items[i].Revents |= base.ZMQ_POLLIN
			}
			if zmqPollFdIsset(items[i].Fd, fds, zmqPollSelectOutEvents, zmqPollSelectOutSet) {
				items[i].Revents |= base.ZMQ_POLLOUT
			}
			if zmqPollFdIsset(items[i].Fd, fds, zmqPollSelectErrEvents, zmqPollSelectErrSet) {
				items[i].Revents |= base.ZMQ_POLLERR
			}
		}

		if items[i].Revents != 0 {
			*nevents++
		}
	}

	return nil
}

func zmqPollMustBreakLoop(timeout int, nevents int, firstPass *bool, clock *base.Clock, now *uint64, end *uint64) bool {
	//  If timeout is zero, exit immediately whether there are events or not.
	if timeout == 0 {
		return true
	}

	//  If there are events to return, we can exit immediately.
	if nevents != 0 {
		return true
	}

	//  At this point we are meant to wait for events but there are none.
	//  If timeout is infinite we can just loop until we get some events.
	if timeout < 0 {
		if *firstPass {
			*firstPass = false
		}
		return false
	}

	//  The timeout is finite and there are no events. In the first pass
	//  we get a timestamp of when the polling have begun. (We assume that
	//  first pass have taken negligible time). We also compute the time
	//  when the polling should time out.
	if *firstPass {
		*now = clock.NowMs()
		*end = *now + uint64(timeout)
		if *now == *end {
			return true
		}
		*firstPass = false
		return false
	}

	//  Find out whether timeout have expired.
	*now = clock.NowMs()
	if *now >= *end {
		return true
	}

	// finally, in all other cases, we just continue
	return false
}

// ppoll is the ppoll () system call: poll () with a timeout given as a
// timespec, NULL to wait forever, and with a signal mask, NULL to leave the
// mask of the thread as it is, that replaces it for the time of the call.
//
// unix.Ppoll is not used: it gives the kernel 0 as the size of the signal
// mask (golang.org/x/sys v0.38.0), which makes the call fail with EINVAL as
// soon as there is a mask.
func ppoll(fds []unix.PollFd, timeout *unix.Timespec, sigmask *unix.Sigset_t) (int, error) {
	//  Size of the sigset_t of the kernel: one bit for each of its 64
	//  signals. (unix.Sigset_t is the one of the C library, which is larger
	//  and starts with the same bits.)
	const sigsetsize = 8

	//  The system call writes the time that is left in its timeout.
	var mutableTimeout *unix.Timespec
	if timeout != nil {
		mutableTimeout = new(unix.Timespec)
		*mutableTimeout = *timeout
	}

	var fdsP unsafe.Pointer
	if len(fds) > 0 {
		fdsP = unsafe.Pointer(&fds[0])
	}
	r0, _, e1 := unix.Syscall6(unix.SYS_PPOLL, uintptr(fdsP), uintptr(len(fds)), uintptr(unsafe.Pointer(mutableTimeout)), uintptr(unsafe.Pointer(sigmask)), sigsetsize, 0)
	if e1 != 0 {
		return -1, e1
	}
	return int(r0), nil
}

// ppollRetryingEINTR is ppoll () with no signal mask that does not return
// EINTR: what pollRetryingEINTR is to poll ().
func ppollRetryingEINTR(fds []unix.PollFd, timeout *unix.Timespec) (int, error) {
	if timeout == nil || (timeout.Sec == 0 && timeout.Nsec == 0) {
		for {
			rc, err := ppoll(fds, timeout, nil)
			if err != unix.EINTR {
				return rc, err
			}
		}
	}
	end := base.ClockNowUs() + uint64(timeout.Sec)*1000000 + uint64(timeout.Nsec+999)/1000
	ts := *timeout
	for {
		rc, err := ppoll(fds, &ts, nil)
		if err != unix.EINTR {
			return rc, err
		}
		now := base.ClockNowUs()
		if now >= end {
			return 0, nil
		}
		ts = unix.NsecToTimespec(int64(end-now) * 1000)
	}
}

// ZmqPpoll is ZmqPoll with a signal mask; a nil sigmask leaves the mask of
// the thread as it is.
//
// It has the semantics of a pselect () based poll, but the three fd_sets
// are an array of pollfd (zmqPollSelectFds) and the wait is ppoll (), which
// takes the same timeout and the same signal mask. The events asked for and
// looked at are the ones select () itself maps its three sets to, so that
// the items get the same revents, and a socket item is still checked
// through ZMQ_EVENTS. What differs from pselect ():
//   - there is no FD_SETSIZE limit on the number of items or on the value
//     of the file descriptors;
//   - ppoll () also wakes up on POLLHUP or POLLERR of a descriptor that
//     select () would not report (one polled for output or for errors
//     only): the loop then goes round without an event until the timeout,
//     where pselect () sleeps.
//
// EINTR. With no signal mask an interrupted wait is restarted, as in
// ZmqPoll (see pollRetryingEINTR). With a signal mask the caller waits for
// a signal on purpose: the call fails with EINTR.
func ZmqPpoll(items []ZmqPollitem, timeout int, sigmask *unix.Sigset_t) (int, error) {
	rc, err := zmqPollCheckItems(items, timeout)
	if rc <= 0 {
		return rc, err
	}

	var clock base.Clock
	clock.CtorClock()
	var now uint64 = 0
	var end uint64 = 0
	fds, err := zmqPollBuildSelectFds(items)
	if err != nil {
		return -1, err
	}

	firstPass := true
	nevents := 0

	for {
		//  Compute the timeout for the subsequent poll.
		var ts unix.Timespec
		ptimeout := zmqPollSelectSetTimeout(timeout, firstPass, now, end, &ts)

		//  Wait for events. Ignore interrupts if there's infinite timeout.
		for {
			var rc int
			var err error
			if sigmask == nil {
				rc, err = ppollRetryingEINTR(fds.pollset, ptimeout)
			} else {
				rc, err = ppoll(fds.pollset, ptimeout, sigmask)
			}
			if rc == -1 {
				base.ErrnoAssert(err == base.EINTR || err == base.EBADF, err)
				return -1, err
			}
			//  select () fails with EBADF when a file descriptor of its sets
			//  is not open; poll () reports it in the revents.
			for i := range fds.pollset {
				if fds.pollset[i].Revents&unix.POLLNVAL != 0 {
					return -1, base.EBADF
				}
			}
			break
		}

		if err := zmqPollSelectCheckEvents(items, &fds, &nevents); err != nil {
			return -1, err
		}

		if zmqPollMustBreakLoop(timeout, nevents, &firstPass, &clock, &now, &end) {
			break
		}
	}

	return nevents, nil
}
