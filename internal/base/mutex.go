package base

import (
	"runtime"
	"sync"
	"sync/atomic"
)

// Mutex is a mutual exclusion lock. A scoped lock is written as Lock
// followed by a deferred (or explicit) Unlock.
//
// Mutex cannot be locked again by the thread that holds it: goroutines have no
// identity to tell the owner by. Code that relies on the recursion has to be
// split so that it does not lock twice (see Ctx.CreateSocketLocked), or has to
// use RecursiveMutex.
type Mutex struct {
	mutex sync.Mutex
}

func (m *Mutex) Lock() {
	m.mutex.Lock()
}

func (m *Mutex) TryLock() bool {
	return m.mutex.TryLock()
}

func (m *Mutex) Unlock() {
	m.mutex.Unlock()
}

// RecursiveMutex is a mutex that the goroutine holding it can lock again: the
// sync mutex of a thread-safe socket. Every API call on such a socket holds
// it, and while holding it the socket sends commands to itself (LaunchChild
// -> SendOwn, commands sent while processing commands...), which goes through
// MailboxSafe.Send, which locks the same mutex again from the same goroutine.
//
// The owner is the goroutine that locked the mutex. Telling it is slow (see
// goroutineId), which is why Mutex stays as it is for everything else.
type RecursiveMutex struct {
	mutex sync.Mutex

	//  Id of the goroutine holding the mutex, 0 when it is not held. It is
	//  written by the holder only, and read by any goroutine to find out
	//  whether it is the holder: hence the atomic.
	owner atomic.Int64

	//  Number of times the owner locked the mutex. Only accessed by the
	//  owner.
	depth int
}

func (rm *RecursiveMutex) Lock() {
	id := goroutineId()
	if rm.owner.Load() == id {
		rm.depth++
		return
	}
	rm.mutex.Lock()
	rm.owner.Store(id)
	rm.depth = 1
}

func (rm *RecursiveMutex) TryLock() bool {
	id := goroutineId()
	if rm.owner.Load() == id {
		rm.depth++
		return true
	}
	if !rm.mutex.TryLock() {
		return false
	}
	rm.owner.Store(id)
	rm.depth = 1
	return true
}

// Unlock must be called by the goroutine that holds the mutex. This is not
// checked, to spare a second goroutineId per lock/unlock pair.
func (rm *RecursiveMutex) Unlock() {
	ZmqAssert(rm.depth > 0)
	rm.depth--
	if rm.depth == 0 {
		rm.owner.Store(0)
		rm.mutex.Unlock()
	}
}

// goroutineId returns the id of the calling goroutine, which stands for the
// calling thread (pthread_self) in RecursiveMutex. The Go runtime does not
// expose it: it is parsed out of the first line of the stack trace
// ("goroutine 123 [running]:"). This is slow (about a microsecond) but
// portable; the cost is only paid by thread-safe sockets (ZMQ_CLIENT,
// ZMQ_SERVER, ZMQ_PEER, ZMQ_RADIO, ZMQ_DISH, ZMQ_SCATTER, ZMQ_GATHER,
// ZMQ_CHANNEL), on each lock of their sync mutex. Ids start at 1.
func goroutineId() int64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	const prefix = "goroutine "
	ZmqAssert(n > len(prefix) && string(buf[:len(prefix)]) == prefix)
	var id int64 = 0
	i := len(prefix)
	for ; i < n && buf[i] >= '0' && buf[i] <= '9'; i++ {
		id = id*10 + int64(buf[i]-'0')
	}
	ZmqAssert(i > len(prefix) && id != 0)
	return id
}
