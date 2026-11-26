package base

import "sync/atomic"

// AtomicCounter is an
// integer that can be incremented/decremented in atomic fashion.
type AtomicCounter struct {
	value atomic.Uint32
}

// Set counter value (not thread-safe).
func (ac *AtomicCounter) Set(value uint32) {
	ac.value.Store(value)
}

// Add is an atomic addition. Returns the old value.
func (ac *AtomicCounter) Add(increment uint32) uint32 {
	return ac.value.Add(increment) - increment
}

// Sub is an atomic subtraction. Returns false if the counter drops to zero.
func (ac *AtomicCounter) Sub(decrement uint32) bool {
	return ac.value.Add(^(decrement - 1)) != 0
}

func (ac *AtomicCounter) Get() uint32 {
	return ac.value.Load()
}
