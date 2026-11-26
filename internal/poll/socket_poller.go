package poll

import (
	"encoding/binary"
	"math"
	"time"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// SocketPollerEvent is an event reported by a SocketPoller
// (zmq_poller_event_t).
type SocketPollerEvent struct {
	Socket   *core.SocketBase
	Fd       base.Fd
	UserData any
	Events   int16
}

// socketPollerItem is a socket or file descriptor registered in a SocketPoller.
type socketPollerItem struct {
	socket      *core.SocketBase
	fd          base.Fd
	userData    any
	events      int16
	pollfdIndex int
}

// SocketPoller polls a set of sockets and file descriptors for events.
type SocketPoller struct {
	//  Used to check whether the object is a socket_poller.
	tag uint32

	//  Signaler used for thread safe sockets polling
	signaler *base.Signaler

	//  List of sockets
	items []socketPollerItem

	//  Does the pollset needs rebuilding?
	needRebuild bool

	//  Should the signaler be used for the thread safe polling?
	useSignaler bool

	//  Size of the pollset
	pollsetSize int

	pollfds []sys.PollFd
}

func isThreadSafe(socket *core.SocketBase) bool {
	// do not use getsockopt here, since that would fail during context termination
	return socket.IsThreadSafe()
}

// compare elements to value
func findIf2[E any, T any](items []E, b int, e int, value T, pred func(item *E, value T) bool) int {
	for ; b != e; b++ {
		if pred(&items[b], value) {
			break
		}
	}
	return b
}

// NewSocketPoller allocates and initialises a socket poller.
func NewSocketPoller() *SocketPoller {
	sp := &SocketPoller{}
	sp.CtorSocketPoller()
	return sp
}

func (sp *SocketPoller) CtorSocketPoller() {
	sp.tag = 0xCAFEBABE
	sp.signaler = nil
	sp.pollfds = nil
	sp.Rebuild()
}

func (sp *SocketPoller) Delete() {
	//  Mark the socket_poller as dead
	sp.tag = 0xdeadbeef

	for it, end := 0, len(sp.items); it != end; it++ {
		// TODO shouldn't this assert that the socket's tag is valid instead?
		if sp.items[it].socket != nil && sp.items[it].socket.CheckTag() &&
			isThreadSafe(sp.items[it].socket) {
			sp.items[it].socket.RemoveSignaler(sp.signaler)
		}
	}

	if sp.signaler != nil {
		sp.signaler.Delete()
		sp.signaler = nil
	}

	if sp.pollfds != nil {
		sp.pollfds = nil
	}
}

// Size returns the number of registered items.
func (sp *SocketPoller) Size() int {
	return len(sp.items)
}

// SocketPollerIsSocket reports whether item is the given socket.
func SocketPollerIsSocket(item *socketPollerItem, socket *core.SocketBase) bool {
	return item.socket == socket
}

// SocketPollerIsFd reports whether item is the given file descriptor.
func SocketPollerIsFd(item *socketPollerItem, fd base.Fd) bool {
	return item.socket == nil && item.fd == fd
}

// CheckTag returns false if object is not a socket.
func (sp *SocketPoller) CheckTag() bool {
	return sp.tag == 0xCAFEBABE
}

// SignalerFd returns the signaler's fd if there is one, otherwise errors.
func (sp *SocketPoller) SignalerFd(fd *base.Fd) error {
	if sp.signaler != nil {
		*fd = sp.signaler.Fd()
		return nil
	}
	// Only thread-safe socket types are guaranteed to have a signaler.
	return base.EINVAL
}

func (sp *SocketPoller) Add(socket *core.SocketBase, userData any, events int16) error {
	if findIf2(sp.items, 0, len(sp.items), socket, SocketPollerIsSocket) !=
		len(sp.items) {
		return base.EINVAL
	}

	if isThreadSafe(socket) {
		if sp.signaler == nil {
			sp.signaler = new(base.Signaler)
			sp.signaler.CtorSignaler()
			//  It is polled with poll (): create its fd now.
			if sp.signaler.Fd() == base.RetiredFd {
				sp.signaler.Delete()
				sp.signaler = nil
				return base.EMFILE
			}
		}

		socket.AddSignaler(sp.signaler)
	}

	item := socketPollerItem{
		socket,
		0,
		userData,
		events,
		-1,
	}
	sp.items = append(sp.items, item)
	sp.needRebuild = true

	return nil
}

func (sp *SocketPoller) AddFd(fd base.Fd, userData any, events int16) error {
	if findIf2(sp.items, 0, len(sp.items), fd, SocketPollerIsFd) !=
		len(sp.items) {
		return base.EINVAL
	}

	item := socketPollerItem{
		nil,
		fd,
		userData,
		events,
		-1,
	}
	sp.items = append(sp.items, item)
	sp.needRebuild = true

	return nil
}

func (sp *SocketPoller) Modify(socket *core.SocketBase, events int16) error {
	it := findIf2(sp.items, 0, len(sp.items), socket, SocketPollerIsSocket)

	if it == len(sp.items) {
		return base.EINVAL
	}

	sp.items[it].events = events
	sp.needRebuild = true

	return nil
}

func (sp *SocketPoller) ModifyFd(fd base.Fd, events int16) error {
	it := findIf2(sp.items, 0, len(sp.items), fd, SocketPollerIsFd)

	if it == len(sp.items) {
		return base.EINVAL
	}

	sp.items[it].events = events
	sp.needRebuild = true

	return nil
}

func (sp *SocketPoller) Remove(socket *core.SocketBase) error {
	it := findIf2(sp.items, 0, len(sp.items), socket, SocketPollerIsSocket)

	if it == len(sp.items) {
		return base.EINVAL
	}

	sp.items = append(sp.items[:it], sp.items[it+1:]...)
	sp.needRebuild = true

	if isThreadSafe(socket) {
		socket.RemoveSignaler(sp.signaler)
	}

	return nil
}

func (sp *SocketPoller) RemoveFd(fd base.Fd) error {
	it := findIf2(sp.items, 0, len(sp.items), fd, SocketPollerIsFd)

	if it == len(sp.items) {
		return base.EINVAL
	}

	sp.items = append(sp.items[:it], sp.items[it+1:]...)
	sp.needRebuild = true

	return nil
}

func (sp *SocketPoller) Rebuild() error {
	sp.useSignaler = false
	sp.pollsetSize = 0
	sp.needRebuild = false

	if sp.pollfds != nil {
		sp.pollfds = nil
	}

	for it, end := 0, len(sp.items); it != end; it++ {
		if sp.items[it].events != 0 {
			if sp.items[it].socket != nil && isThreadSafe(sp.items[it].socket) {
				if !sp.useSignaler {
					sp.useSignaler = true
					sp.pollsetSize++
				}
			} else {
				sp.pollsetSize++
			}
		}
	}

	if sp.pollsetSize == 0 {
		return nil
	}

	sp.pollfds = make([]sys.PollFd, sp.pollsetSize)

	itemNbr := 0

	if sp.useSignaler {
		itemNbr = 1
		sp.pollfds[0].Fd = sys.PollFdFd(sp.signaler.Fd())
		sp.pollfds[0].Events = sys.POLLIN
	}

	for it, end := 0, len(sp.items); it != end; it++ {
		if sp.items[it].events != 0 {
			if sp.items[it].socket != nil {
				if !isThreadSafe(sp.items[it].socket) {
					var fd [core.FdSize]byte
					fdSize := len(fd)
					err := sp.items[it].socket.Getsockopt(base.ZMQ_FD, fd[:], &fdSize)
					base.ZmqAssert(err == nil)
					sp.pollfds[itemNbr].Fd = sys.PollFdFd(core.GetFd(fd[:]))

					sp.pollfds[itemNbr].Events = sys.POLLIN
					itemNbr++
				}
			} else {
				sp.pollfds[itemNbr].Fd = sys.PollFdFd(sp.items[it].fd)
				sp.pollfds[itemNbr].Events = 0
				if sp.items[it].events&base.ZMQ_POLLIN != 0 {
					sp.pollfds[itemNbr].Events |= sys.POLLIN
				}
				if sp.items[it].events&base.ZMQ_POLLOUT != 0 {
					sp.pollfds[itemNbr].Events |= sys.POLLOUT
				}
				if sp.items[it].events&base.ZMQ_POLLPRI != 0 {
					sp.pollfds[itemNbr].Events |= sys.POLLPRI
				}
				sp.items[it].pollfdIndex = itemNbr
				itemNbr++
			}
		}
	}

	return nil
}

// SocketPollerZeroTrailEvents clears events[found:nEvents].
func SocketPollerZeroTrailEvents(events []SocketPollerEvent, nEvents int, found int) {
	for i := found; i < nEvents; i++ {
		events[i].Socket = nil
		events[i].Fd = base.RetiredFd
		events[i].UserData = nil
		events[i].Events = 0
	}
}

// CheckEvents returns the number of events found, or -1 and an error.
func (sp *SocketPoller) CheckEvents(events_ []SocketPollerEvent, nEvents int) (int, error) {
	found := 0
	for it, end := 0, len(sp.items); it != end && found < nEvents; it++ {
		//  The poll item is a 0MQ socket. Retrieve pending events
		//  using the ZMQ_EVENTS socket option.
		if sp.items[it].socket != nil {
			var eventsBuf [4]byte
			eventsSize := len(eventsBuf)
			if err := sp.items[it].socket.Getsockopt(base.ZMQ_EVENTS, eventsBuf[:], &eventsSize); err != nil {
				return -1, err
			}
			events := binary.NativeEndian.Uint32(eventsBuf[:])

			if uint32(int32(sp.items[it].events))&events != 0 {
				events_[found].Socket = sp.items[it].socket
				events_[found].Fd = base.RetiredFd
				events_[found].UserData = sp.items[it].userData
				events_[found].Events = int16(uint32(int32(sp.items[it].events)) & events)
				found++
			}
		} else if sp.items[it].events != 0 {
			//  Else, the poll item is a raw file descriptor, simply convert
			//  the events to zmq_pollitem_t-style format.
			base.ZmqAssert(sp.items[it].pollfdIndex >= 0)
			revents := sp.pollfds[sp.items[it].pollfdIndex].Revents
			var events int16 = 0

			if revents&sys.POLLIN != 0 {
				events |= base.ZMQ_POLLIN
			}
			if revents&sys.POLLOUT != 0 {
				events |= base.ZMQ_POLLOUT
			}
			if revents&sys.POLLPRI != 0 {
				events |= base.ZMQ_POLLPRI
			}
			if revents&^(sys.POLLIN|sys.POLLOUT|sys.POLLPRI) != 0 {
				events |= base.ZMQ_POLLERR
			}

			if events != 0 {
				events_[found].Socket = nil
				events_[found].Fd = sp.items[it].fd
				events_[found].UserData = sp.items[it].userData
				events_[found].Events = events
				found++
			}
		}
	}

	return found, nil
}

// SocketPollerAdjustTimeout updates the polling deadline.
// Return 0 if timeout is expired otherwise 1
func SocketPollerAdjustTimeout(clock *base.Clock, timeout int, now *uint64, end *uint64, firstPass *bool) int {
	//  If the timeout is zero, exit immediately whether there
	//  are events or not.
	if timeout == 0 {
		return 0
	}

	//  At this point we are meant to wait for events but there are none.
	//  If timeout is infinite we can just loop until we get some events.
	if timeout < 0 {
		if *firstPass {
			*firstPass = false
		}
		return 1
	}

	//  The timeout is finite and there are no events. In the first pass
	//  we get a timestamp of when the polling have begun. (We assume that
	//  first pass have taken negligible time). We also compute the time
	//  when the polling should time out.
	*now = clock.NowMs()
	if *firstPass {
		*end = *now + uint64(timeout)
		*firstPass = false
		return 1
	}

	//  Find out whether timeout have expired.
	if *now >= *end {
		return 0
	}

	return 1
}

// Wait waits for events on the registered items and stores at most
// len(events) of them in events. pollTimeout is the timeout of each
// underlying poll. It returns the number of events, or -1 and an error.
func (sp *SocketPoller) Wait(events []SocketPollerEvent, timeout int) (int, error) {
	nEvents := len(events)

	if len(sp.items) == 0 && timeout < 0 {
		return -1, base.EFAULT
	}

	if sp.needRebuild {
		if err := sp.Rebuild(); err != nil {
			return -1, err
		}
	}

	if sp.pollsetSize == 0 {
		if timeout < 0 {
			// Fail instead of trying to sleep forever
			return -1, base.EFAULT
		}
		// We'll report an error (timed out) as if the list was non-empty and
		// no event occurred within the specified timeout. Otherwise the caller
		// needs to check the return value AND the event to avoid using the
		// nullified event data.
		if timeout == 0 {
			return -1, base.EAGAIN
		}
		time.Sleep(time.Duration(timeout) * time.Millisecond)
		return -1, base.EAGAIN
	}

	var clock base.Clock
	clock.CtorClock()
	var now uint64 = 0
	var end uint64 = 0

	firstPass := true

	for {
		//  Compute the timeout for the subsequent poll.
		var pollTimeout int
		if firstPass {
			pollTimeout = 0
		} else if timeout < 0 {
			pollTimeout = -1
		} else {
			pollTimeout = int(min(end-now, uint64(math.MaxInt32)))
		}

		//  Wait for events.
		rc, err := base.PollRetryingEINTR(sp.pollfds[:sp.pollsetSize], pollTimeout)
		if rc == -1 && err == base.EINTR {
			return -1, base.EINTR
		}
		base.ErrnoAssert(rc >= 0, err)

		//  Receive the signal from pollfd
		if sp.useSignaler && sp.pollfds[0].Revents&sys.POLLIN != 0 {
			sp.signaler.Recv()
		}

		//  Check for the events.
		found, err := sp.CheckEvents(events, nEvents)
		if found != 0 {
			if found > 0 {
				SocketPollerZeroTrailEvents(events, nEvents, found)
			}
			return found, err
		}

		//  Adjust timeout or break
		if SocketPollerAdjustTimeout(&clock, timeout, &now, &end, &firstPass) == 0 {
			break
		}
	}
	return -1, base.EAGAIN
}
