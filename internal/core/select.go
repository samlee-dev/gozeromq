//go:build !linux || gozmq_portable

package core

import (
	"slices"
	"time"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// selectFdEntry is a file descriptor registered with Select. Its address
// is the handle.
type selectFdEntry struct {
	fd     base.Fd
	events IPollEvents
	//  The family entry it belongs to.
	family *selectFamilyEntry
}

// SelectHandle identifies a file descriptor registered with Select.
type SelectHandle = *selectFdEntry

type selectFdsSet struct {
	read  sys.FdSet
	write sys.FdSet
	error sys.FdSet
}

func (f *selectFdsSet) copyFrom(other *selectFdsSet) {
	f.read.CopyFrom(&other.read)
	f.write.CopyFrom(&other.write)
	f.error.CopyFrom(&other.error)
}

func (f *selectFdsSet) removeFd(fd base.Fd) {
	f.read.Clear(fd)
	f.write.Clear(fd)
	f.error.Clear(fd)
}

// selectFamilyEntry holds the descriptors of one select () call.
type selectFamilyEntry struct {
	key        int
	fdEntries  []*selectFdEntry
	fdsSet     selectFdsSet
	hasRetired bool
}

// Select implements socket polling mechanism using POSIX.1-2001 select()
// function.
//
// On Windows, select () does not allow
// to mix descriptors from different service providers: the descriptors
// are grouped by address family (selectFamilyOf), one select () call per
// family, and when there is more than one family the loop first waits on
// WSA events for all of them (select_windows.go). On Unix there is one
// family.
type Select struct {
	WorkerPollerBase

	//  The family entries, by key (the address family on Windows, 0 on
	//  Unix), in the order of the keys.
	familyEntries []*selectFamilyEntry

	//  Unix: the largest descriptor registered, for the first argument of
	//  select ().
	maxFd base.Fd

	//  The family entry being polled, and the sets select () returned.
	current *selectFamilyEntry
	local   selectFdsSet
}

func NewSelect(ctx *ThreadCtx) *Select {
	s := &Select{}
	s.CtorSelect(ctx)
	return s
}

func (s *Select) CtorSelect(ctx *ThreadCtx) {
	s.WorkerPollerBase.CtorWorkerPollerBase(ctx)
	s.vWorkerPollerBase = s
	s.maxFd = base.RetiredFd
}

func (s *Select) Delete() {
	s.StopWorker()
	s.WorkerPollerBase.Delete()
}

// familyEntry returns the family entry of key, creating it.
func (s *Select) familyEntry(key int) *selectFamilyEntry {
	i, found := slices.BinarySearchFunc(s.familyEntries, key, func(fe *selectFamilyEntry, key int) int {
		return fe.key - key
	})
	if found {
		return s.familyEntries[i]
	}
	fe := &selectFamilyEntry{key: key}
	s.familyEntries = slices.Insert(s.familyEntries, i, fe)
	return fe
}

func (s *Select) AddFd(fd base.Fd, events IPollEvents) SelectHandle {
	s.CheckThread()
	base.ZmqAssert(fd != base.RetiredFd)
	//  An fd_set of Unix holds the descriptors below FD_SETSIZE.
	base.ZmqAssert(selectFdFits(fd))

	familyEntry := s.familyEntry(selectFamilyOf(fd))
	fdEntry := &selectFdEntry{fd: fd, events: events, family: familyEntry}
	familyEntry.fdEntries = append(familyEntry.fdEntries, fdEntry)
	familyEntry.fdsSet.error.Set(fd)

	if selectTracksMaxFd && (s.maxFd == base.RetiredFd || fd > s.maxFd) {
		s.maxFd = fd
	}

	s.AdjustLoad(1)

	return fdEntry
}

func (s *Select) RmFd(handle SelectHandle) {
	s.CheckThread()
	base.ZmqAssert(handle.fd != base.RetiredFd)

	fd := handle.fd
	familyEntry := handle.family
	handle.fd = base.RetiredFd
	familyEntry.fdsSet.removeFd(fd)
	familyEntry.hasRetired = true

	if selectTracksMaxFd && fd == s.maxFd {
		s.maxFd = base.RetiredFd
		for _, fe := range s.familyEntries {
			for _, e := range fe.fdEntries {
				if e.fd != base.RetiredFd && (s.maxFd == base.RetiredFd || e.fd > s.maxFd) {
					s.maxFd = e.fd
				}
			}
		}
	}

	s.AdjustLoad(-1)
}

func (s *Select) SetPollin(handle SelectHandle) {
	s.CheckThread()
	handle.family.fdsSet.read.Set(handle.fd)
}

func (s *Select) ResetPollin(handle SelectHandle) {
	s.CheckThread()
	handle.family.fdsSet.read.Clear(handle.fd)
}

func (s *Select) SetPollout(handle SelectHandle) {
	s.CheckThread()
	handle.family.fdsSet.write.Set(handle.fd)
}

func (s *Select) ResetPollout(handle SelectHandle) {
	s.CheckThread()
	handle.family.fdsSet.write.Clear(handle.fd)
}

func (s *Select) Stop() {
	s.CheckThread()
}

func SelectMaxFds() int {
	return sys.FD_SETSIZE
}

// Loop is the main event loop.
func (s *Select) Loop() {
	var y waitYield
	y.init(s.selectCurrent)

	for {
		//  Execute any due timers.
		timeout := int(s.ExecuteTimers())

		s.cleanupRetiredAll()

		if len(s.familyEntries) == 0 {
			base.ZmqAssert(s.Load() == 0)

			if timeout == 0 {
				break
			}

			//  No fd left (the mailbox is gone: the thread is stopping) but
			//  timers are pending: sleep until the next one is due.
			time.Sleep(time.Duration(timeout) * time.Millisecond)
			continue
		}

		//  No timer: wait with no limit.
		if timeout == 0 {
			timeout = -1
		}

		if len(s.familyEntries) > 1 {
			//  Windows only: wait for the WSA events of all the families,
			//  then select () each family without waiting.
			events, ok := s.waitWsaEvents(timeout)
			if ok {
				for _, fe := range s.familyEntries {
					s.current = fe
					n, err := s.selectCurrent(0)
					s.dispatch(fe, n, err)
				}
				s.current = nil
			}
			events.close()
			continue
		}

		fe := s.familyEntries[0]
		s.current = fe
		n, err := y.waitEvents(timeout)
		s.dispatch(fe, n, err)
		s.current = nil
	}
}

// selectCurrent is the select () call on the current family entry, on
// copies of its sets: timeout in milliseconds, -1 for no limit.
func (s *Select) selectCurrent(timeout int) (int, error) {
	fe := s.current
	s.local.copyFrom(&fe.fdsSet)
	nfd := 0
	if selectTracksMaxFd {
		nfd = int(s.maxFd) + 1
	}
	return sys.Select(nfd, &s.local.read, &s.local.write, &s.local.error, timeout)
}

// dispatch handles the result of selectCurrent on fe.
func (s *Select) dispatch(fe *selectFamilyEntry, n int, err error) {
	if err != nil {
		//  Windows asserts (wsa_assert); Unix restarts on EINTR.
		base.ErrnoAssert(err == base.EINTR && selectTracksMaxFd, err)
		return
	}
	s.triggerEvents(fe, n)
	s.cleanupRetired(fe)
}

func (s *Select) triggerEvents(fe *selectFamilyEntry, eventCount int) {
	//  Size is cached to avoid iteration through recently added descriptors.
	for i, size := 0, len(fe.fdEntries); i < size && eventCount > 0; i++ {
		//  fe.fdEntries may grow, since in_event/out_event may add
		//  descriptors: index it at each step.
		entry := fe.fdEntries[i]
		if entry.fd == base.RetiredFd {
			continue
		}
		if s.local.read.IsSet(entry.fd) {
			entry.events.InEvent()
			eventCount--
		}

		if entry.fd == base.RetiredFd || eventCount == 0 {
			continue
		}
		if s.local.write.IsSet(entry.fd) {
			entry.events.OutEvent()
			eventCount--
		}

		if entry.fd == base.RetiredFd || eventCount == 0 {
			continue
		}
		if s.local.error.IsSet(entry.fd) {
			entry.events.InEvent()
			eventCount--
		}
	}
}

// cleanupRetired drops the retired descriptors of fe. Returns whether it
// has none left.
func (s *Select) cleanupRetired(fe *selectFamilyEntry) bool {
	if fe.hasRetired {
		fe.hasRetired = false
		fe.fdEntries = slices.DeleteFunc(fe.fdEntries, func(e *selectFdEntry) bool {
			return e.fd == base.RetiredFd
		})
	}
	return len(fe.fdEntries) == 0
}

// cleanupRetiredAll cleans up every family entry, and drops the ones left
// empty.
func (s *Select) cleanupRetiredAll() {
	s.familyEntries = slices.DeleteFunc(s.familyEntries, s.cleanupRetired)
}
