package base

import "sync/atomic"

// AtomicPtr encapsulates several atomic operations on pointers.
type AtomicPtr[T any] struct {
	ptr atomic.Pointer[T]
}

// Set value of atomic pointer in a non-threadsafe way. Use this function
// only when you are sure that at most one thread is accessing the pointer at
// the moment.
func (ap *AtomicPtr[T]) Set(ptr *T) {
	ap.ptr.Store(ptr)
}

// Xchg performs atomic 'exchange pointers' operation. Pointer is set to the
// 'val' value. Old value is returned.
func (ap *AtomicPtr[T]) Xchg(val *T) *T {
	return ap.ptr.Swap(val)
}

// Cas performs atomic 'compare and swap' operation on the pointer. The
// pointer is compared to 'cmp' argument and if they are equal, its value is
// set to 'val'. Old value of the pointer is returned.
func (ap *AtomicPtr[T]) Cas(cmp *T, val *T) *T {
	for {
		if ap.ptr.CompareAndSwap(cmp, val) {
			return cmp
		}
		old := ap.ptr.Load()
		if old != cmp {
			return old
		}
	}
}

// AtomicValue is a plain integer accessed with atomic operations, so that
// structures holding one (Options) can still be copied. It is 32 bits, as
// a C int: a 64-bit atomic needs an 8-byte aligned address on 32-bit
// systems (ARM, 386), which a field inside a struct does not always have.
type AtomicValue struct {
	value int32
}

func (av *AtomicValue) Store(value int) {
	atomic.StoreInt32(&av.value, int32(value))
}

func (av *AtomicValue) Load() int {
	return int(atomic.LoadInt32(&av.value))
}
