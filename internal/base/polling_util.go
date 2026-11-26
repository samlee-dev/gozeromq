package base

import "math"

// FastVector is a fixed-size vector of at least s items, s being a
// constructor argument.
type FastVector[T any] struct {
	buf []T
}

// NewFastVector allocates and initialises a vector.
func NewFastVector[T any](nitems int, s int) *FastVector[T] {
	fv := &FastVector[T]{}
	fv.CtorFastVector(nitems, s)
	return fv
}

func (fv *FastVector[T]) CtorFastVector(nitems int, s int) {
	if nitems > s {
		fv.buf = make([]T, nitems)
		//  TODO since this function is called by a client, we could return errno == ENOMEM here
	} else {
		fv.buf = make([]T, s)
	}
}

// At returns a pointer to item i.
func (fv *FastVector[T]) At(i int) *T {
	return &fv.buf[i]
}

func (fv *FastVector[T]) Delete() {
	fv.buf = nil
}

// ResizableFastVector is a vector that uses a static buffer of s items, s
// being a constructor argument, until it is resized beyond it; dynamicBuf is
// nil until then.
type ResizableFastVector[T any] struct {
	staticBuf  []T
	dynamicBuf []T
}

// NewResizableFastVector allocates and initialises a vector.
func NewResizableFastVector[T any](s int) *ResizableFastVector[T] {
	rfv := &ResizableFastVector[T]{}
	rfv.CtorResizableFastVector(s)
	return rfv
}

func (rfv *ResizableFastVector[T]) CtorResizableFastVector(s int) {
	rfv.staticBuf = make([]T, s)
	rfv.dynamicBuf = nil
}

func (rfv *ResizableFastVector[T]) Resize(nitems int) {
	if rfv.dynamicBuf != nil {
		if nitems <= len(rfv.dynamicBuf) {
			rfv.dynamicBuf = rfv.dynamicBuf[:nitems]
		} else {
			rfv.dynamicBuf = append(rfv.dynamicBuf, make([]T, nitems-len(rfv.dynamicBuf))...)
		}
	} else if nitems > len(rfv.staticBuf) {
		rfv.dynamicBuf = make([]T, nitems)
		//  TODO since this function is called by a client, we could return errno == ENOMEM here
		copy(rfv.dynamicBuf, rfv.staticBuf)
	}
}

func (rfv *ResizableFastVector[T]) GetBuf() []T {
	if rfv.dynamicBuf != nil {
		return rfv.dynamicBuf
	}
	return rfv.staticBuf
}

// At returns a pointer to item i.
func (rfv *ResizableFastVector[T]) At(i int) *T {
	return &rfv.GetBuf()[i]
}

func (rfv *ResizableFastVector[T]) Delete() {
	rfv.dynamicBuf = nil
}

// Timeout is a poll timeout in milliseconds, -1 for infinite.
type Timeout = int

// ComputeTimeout returns the timeout of the next poll: 0 on the first pass,
// -1 for an infinite timeout, otherwise the time left until end.
func ComputeTimeout(firstPass bool, timeout int, now uint64, end uint64) Timeout {
	if firstPass {
		return 0
	}

	if timeout < 0 {
		return -1
	}

	return Timeout(min(end-now, uint64(math.MaxInt32)))
}

// TODO(port): the fd_set helpers of select() based builds (valid pollset bytes, optimized and resizable fd sets)
