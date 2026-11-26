package base

// Ypipe is a lock-free queue implementation. Only a
// single thread can read from the pipe at any specific moment. Only a single
// thread can write to the pipe at any specific moment. T is the type of the
// object in the queue. N is granularity of the pipe, i.e. how many items are
// needed to perform next memory allocation.
type Ypipe[T any] struct {
	//  Allocation-efficient queue to store pipe items.
	//  Front of the queue points to the first prefetched item, back of
	//  the pipe points to last un-flushed item. Front is used only by
	//  reader thread, while back is used only by writer thread.
	queue Yqueue[T]

	//  Points to the first un-flushed item. This variable is used
	//  exclusively by writer thread.
	w *T

	//  Points to the first un-prefetched item. This variable is used
	//  exclusively by reader thread.
	r *T

	//  Points to the first item to be flushed in the future.
	f *T

	//  The single point of contention between writer and reader thread.
	//  Points past the last flushed item. If it is nil,
	//  reader is asleep. This pointer should be always accessed using
	//  atomic operations.
	c AtomicPtr[T]
}

// NewYpipe allocates and initialises a pipe.
func NewYpipe[T any](n int) *Ypipe[T] {
	y := &Ypipe[T]{}
	y.CtorYpipe(n)
	return y
}

// CtorYpipe initialises the pipe.
func (y *Ypipe[T]) CtorYpipe(n int) {
	y.queue.CtorYqueue(n)

	//  Insert terminator element into the queue.
	y.queue.Push()

	//  Let all the pointers to point to the terminator.
	//  (unless pipe is dead, in which case c is set to nil).
	y.r = y.queue.Back()
	y.w = y.r
	y.f = y.r
	y.c.Set(y.queue.Back())
}

// Delete releases the queue: the pipe must not be used any more.
func (y *Ypipe[T]) Delete() {
	y.queue.Delete()
	y.r, y.w, y.f = nil, nil, nil
	y.c.Set(nil)
}

// Write an item to the pipe.  Don't flush it yet. If incomplete is set to
// true the item is assumed to be continued by items subsequently written to
// the pipe. Incomplete items are never flushed down the stream.
func (y *Ypipe[T]) Write(value *T, incomplete bool) {
	//  Place the value to the queue, add new terminator element.
	*y.queue.Back() = *value
	y.queue.Push()

	//  Move the "flush up to here" poiter.
	if !incomplete {
		y.f = y.queue.Back()
	}
}

// Unwrite pops an incomplete item from the pipe. Returns true if such item
// exists, false otherwise.
func (y *Ypipe[T]) Unwrite(value *T) bool {
	if y.f == y.queue.Back() {
		return false
	}
	y.queue.Unpush()
	*value = *y.queue.Back()
	return true
}

// Flush all the completed items into the pipe. Returns false if the reader
// thread is sleeping. In that case, caller is obliged to wake the reader up
// before using the pipe again.
func (y *Ypipe[T]) Flush() bool {
	//  If there are no un-flushed items, do nothing.
	if y.w == y.f {
		return true
	}

	//  Try to set 'c' to 'f'.
	if y.c.Cas(y.w, y.f) != y.w {
		//  Compare-and-swap was unseccessful because 'c' is nil.
		//  This means that the reader is asleep. Therefore we don't
		//  care about thread-safeness and update c in non-atomic
		//  manner. We'll return false to let the caller know
		//  that reader is sleeping.
		y.c.Set(y.f)
		y.w = y.f
		return false
	}

	//  Reader is alive. Nothing special to do now. Just move
	//  the 'first un-flushed item' pointer to 'f'.
	y.w = y.f
	return true
}

// CheckRead checks whether item is available for reading.
func (y *Ypipe[T]) CheckRead() bool {
	//  Was the value prefetched already? If so, return.
	if y.queue.Front() != y.r && y.r != nil {
		return true
	}

	//  There's no prefetched value, so let us prefetch more values.
	//  Prefetching is to simply retrieve the
	//  pointer from c in atomic fashion. If there are no
	//  items to prefetch, set c to nil (using compare-and-swap).
	y.r = y.c.Cas(y.queue.Front(), nil)

	//  If there are no elements prefetched, exit.
	//  During pipe's lifetime r should never be nil, however,
	//  it can happen during pipe shutdown when items
	//  are being deallocated.
	if y.queue.Front() == y.r || y.r == nil {
		return false
	}

	//  There was at least one value prefetched.
	return true
}

// Read an item from the pipe. Returns false if there is no value available.
func (y *Ypipe[T]) Read(value *T) bool {
	//  Try to prefetch a value.
	if !y.CheckRead() {
		return false
	}

	//  There was at least one value prefetched.
	//  Return it to the caller.
	*value = *y.queue.Front()
	y.queue.Pop()
	return true
}

// Probe applies the function fn to the first element in the pipe and returns
// the value returned by the fn. The pipe mustn't be empty or the function
// crashes.
func (y *Ypipe[T]) Probe(fn func(*T) bool) bool {
	rc := y.CheckRead()
	ZmqAssert(rc)

	return fn(y.queue.Front())
}
