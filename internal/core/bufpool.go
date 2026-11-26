package core

import (
	"math/bits"
	"sync"
	"sync/atomic"
)

// Buffer pool for large messages: reused buffers avoid the zeroing,
// garbage collection and page faults of a new buffer per message. A buffer
// returns to the pool when its content is freed (Msg.Close), never after
// Msg.DetachData. Only code that overwrites the whole buffer takes one:
// InitBuffer and the decoders.

const (
	bufPoolMin = 1 << 10
	bufPoolMax = 1 << 26
	//  Four size classes per power of two (1, 1.25, 1.5, 1.75 times it).
	bufClassesPerPow2 = 4
	bufPoolMinShift   = 10
	bufPoolMaxShift   = 26
	bufClasses        = (bufPoolMaxShift-bufPoolMinShift)*bufClassesPerPow2 + 1
)

var bufPools [bufClasses]struct {
	sync.Pool
	//  Approximate number of pooled buffers: a Get on an empty sync.Pool
	//  scans every P, and the pool is usually empty on inproc.
	avail atomic.Int64
	_     [40]byte //  one cache line per class
}

// bufClass returns the size class of a buffer of size bytes and the size
// of the buffers of that class; size must be in [bufPoolMin, bufPoolMax].
func bufClass(size int) (class int, classSize int) {
	shift := bits.Len(uint(size)) - 1
	pow := 1 << shift
	step := pow / bufClassesPerPow2
	quarters := (size - pow + step - 1) / step //  0 to 4
	class = (shift-bufPoolMinShift)*bufClassesPerPow2 + quarters
	return class, pow + quarters*step
}

// newPooledContent returns the content of a message of size bytes: a copy
// of src when src is not nil, undefined data otherwise. A new buffer gets
// the capacity of its size class, so that it can be reused for this size.
func newPooledContent(size int, src []byte) *MsgContent {
	if size < bufPoolMin || size > bufPoolMax {
		if src != nil {
			return &MsgContent{data: append([]byte(nil), src...)}
		}
		return &MsgContent{data: make([]byte, size)}
	}
	class, classSize := bufClass(size)
	if pool := &bufPools[class]; pool.avail.Load() > 0 {
		if p, _ := pool.Get().(*[]byte); p != nil {
			pool.avail.Add(-1)
			data := (*p)[:size]
			copy(data, src)
			return &MsgContent{data: data, pooled: true}
		}
		pool.avail.Store(0)
	}
	var buf []byte
	switch {
	case src != nil && classSize == size:
		//  Appending nothing to src would return src itself, not a copy.
		buf = append([]byte(nil), src...)
	case src != nil:
		//  Copies without zeroing first; only the spare capacity is cleared.
		buf = append(src[:size:size], make([]byte, classSize-size)...)
	default:
		buf = make([]byte, classSize)
	}
	return &MsgContent{data: buf[:size], pooled: true}
}

// putBuf gives the buffer of a freed content back to the pool. The pool
// keeps &content.data, so the content must not be used afterwards.
func putBuf(content *MsgContent) {
	c := cap(content.data)
	content.pooled = false
	if c < bufPoolMin || c > bufPoolMax {
		return
	}
	class, classSize := bufClass(c)
	if classSize > c {
		class--
	}
	content.data = content.data[:c]
	content.ffn, content.hint = nil, nil
	bufPools[class].Put(&content.data)
	bufPools[class].avail.Add(1)
}
