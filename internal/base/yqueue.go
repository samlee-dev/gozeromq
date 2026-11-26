package base

import "sync"

// Yqueue is an efficient queue implementation. The main
// goal is to minimise number of allocations/deallocations needed. Thus
// yqueue allocates/deallocates elements in batches of N.
//
// yqueue allows one thread to use push/back function and another one to use
// pop/front functions. However, user must ensure that there's no pop on the
// empty queue and that both threads don't access the same element in
// unsynchronised manner.
//
// T is the type of the object in the queue. N is granularity of the queue
// (how many pushes have to be done till actual memory allocation is
// required); it is a constructor argument.
type Yqueue[T any] struct {
	n int

	//  Back position may point to invalid memory if the queue is empty,
	//  while begin & end positions are always valid. Begin position is
	//  accessed exclusively be queue reader (front/pop), while back and
	//  end positions are accessed exclusively by queue writer (back/push).
	beginChunk *yqueueChunk[T]
	beginPos   int
	backChunk  *yqueueChunk[T]
	backPos    int
	endChunk   *yqueueChunk[T]
	endPos     int

	//  People are likely to produce and consume at similar rates.  In
	//  this scenario holding onto the most recently freed chunk saves
	//  us from having to call malloc/free.
	spareChunk AtomicPtr[yqueueChunk[T]]

	//  Where freed chunks go: a chunk holds pointers, and
	//  allocating one means zeroing it and the garbage collector scanning
	//  it, so they are recycled. One pool for all the queues of the same
	//  element type and granularity (see chunkPool).
	freeChunks *sync.Pool
}

// chunkPools holds the pools of chunks, one per element type and
// granularity: map[chunkKey[T]]*sync.Pool. A pool per queue would cost an
// allocation per processor on its first use.
var chunkPools sync.Map

type chunkKey[T any] struct{ n int }

func chunkPool[T any](n int) *sync.Pool {
	if p, ok := chunkPools.Load(chunkKey[T]{n}); ok {
		return p.(*sync.Pool)
	}
	p, _ := chunkPools.LoadOrStore(chunkKey[T]{n}, new(sync.Pool))
	return p.(*sync.Pool)
}

// Delete gives the chunks of the queue back to the pool. The queue must
// not be used any more, by either thread.
func (y *Yqueue[T]) Delete() {
	for c := y.beginChunk; c != nil; {
		next := c.next
		y.freeChunk(c)
		c = next
	}
	if sc := y.spareChunk.Xchg(nil); sc != nil {
		y.freeChunk(sc)
	}
	y.beginChunk, y.backChunk, y.endChunk = nil, nil, nil
}

// freeChunk puts a chunk in the pool, cleared: what its elements point to
// must not be kept alive.
func (y *Yqueue[T]) freeChunk(c *yqueueChunk[T]) {
	clear(c.values)
	c.prev, c.next = nil, nil
	y.freeChunks.Put(c)
}

// yqueueChunk is an individual memory chunk to hold
// N elements.
type yqueueChunk[T any] struct {
	values []T
	prev   *yqueueChunk[T]
	next   *yqueueChunk[T]
}

// CtorYqueue creates the queue.
func (y *Yqueue[T]) CtorYqueue(n int) {
	y.n = n
	y.freeChunks = chunkPool[T](n)
	y.beginChunk = y.AllocateChunk()
	y.beginPos = 0
	y.backChunk = nil
	y.backPos = 0
	y.endChunk = y.beginChunk
	y.endPos = 0
}

// Front returns reference to the front element of the queue. If the queue
// is empty, behaviour is undefined.
func (y *Yqueue[T]) Front() *T {
	return &y.beginChunk.values[y.beginPos]
}

// Back returns reference to the back element of the queue. If the queue is
// empty, behaviour is undefined.
func (y *Yqueue[T]) Back() *T {
	return &y.backChunk.values[y.backPos]
}

// Push adds an element to the back end of the queue.
func (y *Yqueue[T]) Push() {
	y.backChunk = y.endChunk
	y.backPos = y.endPos

	y.endPos++
	if y.endPos != y.n {
		return
	}

	sc := y.spareChunk.Xchg(nil)
	if sc != nil {
		y.endChunk.next = sc
		sc.prev = y.endChunk
	} else {
		y.endChunk.next = y.AllocateChunk()
		y.endChunk.next.prev = y.endChunk
	}
	y.endChunk = y.endChunk.next
	y.endPos = 0
}

// Unpush removes element from the back end of the queue. In other words it
// rollbacks last push to the queue. Take care: Caller is responsible for
// destroying the object being unpushed. The caller must also guarantee that
// the queue isn't empty when unpush is called. It cannot be done
// automatically as the read side of the queue can be managed by different,
// completely unsynchronised thread.
func (y *Yqueue[T]) Unpush() {
	//  First, move 'back' one position backwards.
	if y.backPos != 0 {
		y.backPos--
	} else {
		y.backPos = y.n - 1
		y.backChunk = y.backChunk.prev
	}

	//  Now, move 'end' position backwards. Note that obsolete end chunk
	//  is not used as a spare chunk. The analysis shows that doing so
	//  would require free and atomic operation per chunk deallocated
	//  instead of a simple free.
	if y.endPos != 0 {
		y.endPos--
	} else {
		y.endPos = y.n - 1
		y.endChunk = y.endChunk.prev
		y.endChunk.next = nil
	}
}

// Pop removes an element from the front end of the queue.
func (y *Yqueue[T]) Pop() {
	//  Drop the references of the element: what it points to would
	//  otherwise be kept alive by the slot (a large message's data) until
	//  the chunk is reused.
	var zero T
	y.beginChunk.values[y.beginPos] = zero
	y.beginPos++
	if y.beginPos == y.n {
		o := y.beginChunk
		y.beginChunk = y.beginChunk.next
		y.beginChunk.prev = nil
		y.beginPos = 0

		//  'o' has been more recently used than spareChunk,
		//  so for cache reasons we'll get rid of the spare and
		//  use 'o' as the spare.
		o.next = nil
		if old := y.spareChunk.Xchg(o); old != nil {
			//  Every element of a chunk left behind was popped, and so
			//  cleared.
			old.prev, old.next = nil, nil
			y.freeChunks.Put(old)
		}
	}
}

func (y *Yqueue[T]) AllocateChunk() *yqueueChunk[T] {
	if c, _ := y.freeChunks.Get().(*yqueueChunk[T]); c != nil {
		return c
	}
	return &yqueueChunk[T]{values: make([]T, y.n)}
}
