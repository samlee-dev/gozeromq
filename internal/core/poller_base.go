package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// PollerBase holds the timers and the load shared by the pollers.
type PollerBase struct {
	//  Clock instance private to this I/O thread.
	clock base.Clock

	//  List of active timers, ordered by expiration time.
	timers []pollerBaseTimer

	//  Load of the poller. Currently the number of file descriptors
	//  registered.
	load base.AtomicCounter
}

type pollerBaseTimerInfo struct {
	sink IPollEvents
	id   int
}

type pollerBaseTimer struct {
	expiration uint64
	info       pollerBaseTimerInfo
}

func (pb *PollerBase) CtorPollerBase() {
	pb.clock.CtorClock()
}

func (pb *PollerBase) Delete() {
	//  Make sure there is no more load on the shutdown.
	base.ZmqAssert(pb.Load() == 0)
}

// Load returns load of the poller. Note that this function can be invoked
// from a different thread!
func (pb *PollerBase) Load() int {
	return int(pb.load.Get())
}

// AdjustLoad is called by individual poller implementations to manage the
// load.
func (pb *PollerBase) AdjustLoad(amount int) {
	if amount > 0 {
		pb.load.Add(uint32(amount))
	} else if amount < 0 {
		pb.load.Sub(uint32(-amount))
	}
}

// AddTimer adds a timeout to expire in timeout milliseconds. After the
// expiration, TimerEvent on sink object will be called with argument set to
// id.
func (pb *PollerBase) AddTimer(timeout int, sink IPollEvents, id int) {
	expiration := pb.clock.NowMs() + uint64(timeout)
	info := pollerBaseTimerInfo{sink, id}
	i := len(pb.timers)
	for i > 0 && pb.timers[i-1].expiration > expiration {
		i--
	}
	pb.timers = append(pb.timers, pollerBaseTimer{})
	copy(pb.timers[i+1:], pb.timers[i:])
	pb.timers[i] = pollerBaseTimer{expiration, info}
}

// CancelTimer cancels the timer created by sink object with ID equal to id.
func (pb *PollerBase) CancelTimer(sink IPollEvents, id int) {
	//  Complexity of this operation is O(n). We assume it is rarely used.
	for i := range pb.timers {
		if pb.timers[i].info.sink == sink && pb.timers[i].info.id == id {
			pb.timers = append(pb.timers[:i], pb.timers[i+1:]...)
			return
		}
	}

	//  We should generally never get here. Calling CancelTimer on
	//  an already expired or canceled timer (or even worse - on a timer which
	//  never existed, supplying bad sink and/or id values) does not make any
	//  sense.
	//  But in some edge cases this might happen: a TimerEvent call from
	//  ExecuteTimers might call CancelTimer on an already canceled (deleted)
	//  timer.
	//  As soon as that is resolved an assertion should be put here.
}

// ExecuteTimers executes any timers that are due. Returns number of
// milliseconds to wait to match the next timer or 0 meaning "no timers".
func (pb *PollerBase) ExecuteTimers() uint64 {
	//  Fast track.
	if len(pb.timers) == 0 {
		return 0
	}

	//  Get the current time.
	current := pb.clock.NowMs()

	//  Execute the timers that are already due.
	var res uint64
	for {
		it := pb.timers[0]

		//  If we have to wait to execute the item, same will be true for
		//  all the following items because multimap is sorted. Thus we can
		//  stop checking the subsequent timers.
		if it.expiration > current {
			res = it.expiration - current
			break
		}

		//  Save and remove the timer because the TimerEvent call might delete
		//  exactly this timer and then the iterator will be invalid.
		timerTemp := it.info
		pb.timers = pb.timers[1:]

		//  Trigger the timer.
		timerTemp.sink.TimerEvent(timerTemp.id)

		if len(pb.timers) == 0 {
			break
		}
	}

	//  Return the time to wait for the next timer (at least 1ms), or 0, if
	//  there are no more timers.
	return res
}

// IWorkerPollerBase holds the overridable methods of WorkerPollerBase.
type IWorkerPollerBase interface {
	// Main event loop.
	Loop()
}

// WorkerPollerBase is the base for a poller with a single worker thread.
type WorkerPollerBase struct {
	PollerBase

	vWorkerPollerBase IWorkerPollerBase

	// Reference to ZMQ context.
	ctx *ThreadCtx

	//  Handle of the physical thread doing the I/O work.
	worker base.Thread
}

func (wpb *WorkerPollerBase) CtorWorkerPollerBase(ctx *ThreadCtx) {
	wpb.PollerBase.CtorPollerBase()
	wpb.ctx = ctx
	wpb.worker.CtorThread()
}

// StopWorker stops the worker thread. Should be called from the destructor
// of the leaf class.
func (wpb *WorkerPollerBase) StopWorker() {
	wpb.worker.Stop()
}

// Start starts the poller.
func (wpb *WorkerPollerBase) Start(name string) {
	base.ZmqAssert(wpb.Load() > 0)
	wpb.ctx.StartThread(&wpb.worker, workerPollerBaseWorkerRoutine, wpb, name)
}

// CheckThread checks whether the currently executing thread is the worker
// thread via an assertion. Should be called by the AddFd, RmFd,
// Set*, Reset* functions to ensure correct usage.
func (wpb *WorkerPollerBase) CheckThread() {
	base.ZmqAssert(!wpb.worker.Started() || wpb.worker.IsCurrentThread())
}

// workerPollerBaseWorkerRoutine is the main worker thread routine.
func workerPollerBaseWorkerRoutine(arg any) {
	arg.(*WorkerPollerBase).vWorkerPollerBase.Loop()
}
