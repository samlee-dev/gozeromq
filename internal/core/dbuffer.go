package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// Dbuffer is a single-producer single-consumer double-buffer implementation.
//
// The producer writes to a back buffer and then tries to swap
// pointers between the back and front buffers. If it fails,
// due to the consumer reading from the front buffer, it just
// gives up, which is ok since writes are many and redundant.
//
// The reader simply reads from the front buffer.
//
// hasMsg keeps track of whether there has been a not yet read value written,
// it is used by YpipeConflate to mimic Ypipe functionality regarding a reader
// being asleep
type Dbuffer struct {
	storage     [2]Msg
	back, front *Msg

	sync   base.Mutex
	hasMsg bool
}

func (d *Dbuffer) CtorDbuffer() {
	d.back = &d.storage[0]
	d.front = &d.storage[1]
	d.hasMsg = false
	d.back.Init()
	d.front.Init()
}

func (d *Dbuffer) Delete() {
	d.back.Close()
	d.front.Close()
}

func (d *Dbuffer) Write(value *Msg) {
	base.ZmqAssert(value.Check())
	*d.back = *value

	base.ZmqAssert(d.back.Check())

	if d.sync.TryLock() {
		d.front.Move(d.back)
		d.hasMsg = true

		d.sync.Unlock()
	}
}

func (d *Dbuffer) Read(value *Msg) bool {
	if value == nil {
		return false
	}

	{
		d.sync.Lock()
		defer d.sync.Unlock()
		if !d.hasMsg {
			return false
		}

		base.ZmqAssert(d.front.Check())

		*value = *d.front
		d.front.Init() // avoid double free

		d.hasMsg = false
		return true
	}
}

func (d *Dbuffer) CheckRead() bool {
	d.sync.Lock()
	defer d.sync.Unlock()

	return d.hasMsg
}

func (d *Dbuffer) Probe(fn func(*Msg) bool) bool {
	d.sync.Lock()
	defer d.sync.Unlock()
	return fn(d.front)
}
