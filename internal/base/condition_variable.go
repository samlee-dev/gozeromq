package base

import (
	"sync"
	"time"
)

// ConditionVariable encapsulates OS mutex in a platform-independent way.
//
// Go's sync.Cond cannot wait with a timeout, so the condition is a channel:
// broadcast closes the current channel, which wakes up every thread waiting
// on it, and installs a new one for the waiters to come. (Together with
// thread.go this is the only place in this package that uses channels.)
type ConditionVariable struct {
	//  Protects cond.
	condSync sync.Mutex

	//  Closed by the next broadcast.
	cond chan struct{}
}

func (cv *ConditionVariable) CtorConditionVariable() {
	cv.cond = make(chan struct{})
}

// Wait returns nil when woken up by a broadcast and EAGAIN when timeout (in
// milliseconds, -1 for infinite) expired first.
func (cv *ConditionVariable) Wait(mutex *RecursiveMutex, timeout int) error {
	// this assumes that the mutex has been locked by the caller

	//  Start waiting before the mutex is released: a broadcast issued by a
	//  thread that locks the mutex after us closes this very channel, so it
	//  cannot be missed.
	cv.condSync.Lock()
	cond := cv.cond
	cv.condSync.Unlock()

	// unlock mutex and wait for Broadcast, lock mutex after Broadcast
	//  (One level of the recursive mutex is released: callers wait with it
	//  locked once.)
	var err error
	mutex.Unlock()
	if timeout == -1 {
		<-cond
	} else {
		timer := time.NewTimer(time.Duration(timeout) * time.Millisecond)
		select {
		case <-cond:
		case <-timer.C:
			// time expired
			err = EAGAIN
		}
		timer.Stop()
	}
	mutex.Lock()
	return err
}

func (cv *ConditionVariable) Broadcast() {
	// this assumes that the mutex associated with cv has been locked by the caller
	cv.condSync.Lock()
	close(cv.cond)
	cv.cond = make(chan struct{})
	cv.condSync.Unlock()
}
