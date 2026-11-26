package codec

import (
	"sync"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// CSingleAllocator is the static buffer allocator policy: one fixed buffer.
type CSingleAllocator struct {
	bufSize int
	buf     []byte
}

func NewCSingleAllocator(bufsize int) *CSingleAllocator {
	csa := &CSingleAllocator{}
	csa.CtorCSingleAllocator(bufsize)
	return csa
}

func (csa *CSingleAllocator) CtorCSingleAllocator(bufsize int) {
	csa.bufSize = bufsize
	csa.buf = make([]byte, csa.bufSize)
}

func (csa *CSingleAllocator) Delete() {
	csa.buf = nil
}

// Allocate returns the buffer; the slice has length Size().
func (csa *CSingleAllocator) Allocate() []byte {
	return csa.buf
}

func (csa *CSingleAllocator) Deallocate() {
}

func (csa *CSingleAllocator) Size() int {
	return csa.bufSize
}

// Resize: this buffer is fixed, size must not be changed
func (csa *CSingleAllocator) Resize(newSize int) {
}

// sharedMessageMemoryAllocatorBuf is the block of memory that
// SharedMessageMemoryAllocator allocates: a reference counter and the
// reception buffer. A pointer to it is the result of Buffer and Release and
// the hint of SharedMessageMemoryAllocatorCallDecRef.
type sharedMessageMemoryAllocatorBuf struct {
	//  Number of references to the block: one for the allocator (the
	//  decoder) while it uses the block, plus one for each zero-copy message
	//  whose data are stored in the block.
	refcnt base.AtomicCounter

	//  The reception buffer.
	data []byte
}

// sharedBufPool recycles the blocks whose messages are all closed, so that
// a new block does not have to be allocated, zeroed and later collected.
var sharedBufPool sync.Pool

// contentChunk is the number of MsgContent allocated at a time.
const contentChunk = 16

// SharedMessageMemoryAllocator allocates a reference counted buffer which is used by V2Decoder
// to use zero-copy Msg.InitWithData to create messages with memory from this buffer as
// data storage.
//
// The buffer is allocated with a reference count of 1 to make sure that is is alive while
// decoding messages. Otherwise, it is possible that e.g. the first message increases the count
// from zero to one, gets passed to the user application, processed in the user thread and deleted
// which would then deallocate the buffer. The drawback is that the buffer may be allocated longer
// than necessary because it is only deleted when allocate is called the next time.
type SharedMessageMemoryAllocator struct {
	buf     *sharedMessageMemoryAllocatorBuf
	bufSize int
	maxSize int
	//  Up to maxCounters MsgContent may be handed out per block, one per
	//  zero-copy message. Most of them are never used (maxCounters is for
	//  the smallest zero-copy messages) and they would be scanned by the GC:
	//  they are allocated in chunks, when needed. msgContent is what is left of the current
	//  chunk, contentsLeft the number that may still be handed out.
	msgContent   []core.MsgContent
	contentsLeft int
	maxCounters  int
}

func NewSharedMessageMemoryAllocator(bufsize int) *SharedMessageMemoryAllocator {
	smma := &SharedMessageMemoryAllocator{}
	smma.CtorSharedMessageMemoryAllocator(bufsize)
	return smma
}

// NewSharedMessageMemoryAllocatorMaxMessages creates an allocator for a
// maximum number of messages
func NewSharedMessageMemoryAllocatorMaxMessages(bufsize int, maxMessages int) *SharedMessageMemoryAllocator {
	smma := &SharedMessageMemoryAllocator{}
	smma.CtorSharedMessageMemoryAllocatorMaxMessages(bufsize, maxMessages)
	return smma
}

func (smma *SharedMessageMemoryAllocator) CtorSharedMessageMemoryAllocator(bufsize int) {
	smma.buf = nil
	smma.bufSize = 0
	smma.maxSize = bufsize
	smma.msgContent = nil
	smma.maxCounters = (smma.maxSize + core.MsgMaxVsmSize - 1) / core.MsgMaxVsmSize
}

// CtorSharedMessageMemoryAllocatorMaxMessages initializes an allocator for
// a maximum number of messages per buffer.
func (smma *SharedMessageMemoryAllocator) CtorSharedMessageMemoryAllocatorMaxMessages(bufsize int, maxMessages int) {
	smma.buf = nil
	smma.bufSize = 0
	smma.maxSize = bufsize
	smma.msgContent = nil
	smma.maxCounters = maxMessages
}

func (smma *SharedMessageMemoryAllocator) Delete() {
	smma.Deallocate()
}

// Allocate a new buffer
//
// This releases the current buffer to be bound to the lifetime of the messages
// created on this buffer.
//
// The returned slice is the reception buffer; its length is Size().
func (smma *SharedMessageMemoryAllocator) Allocate() []byte {
	if smma.buf != nil {
		// release reference count to couple lifetime to messages
		c := &smma.buf.refcnt

		// if refcnt drops to 0, there are no message using the buffer
		// because either all messages have been closed or only vsm-messages
		// were created
		if c.Sub(1) {
			// buffer is still in use as message data. "Release" it and create a new one
			// release pointer because we are going to create a new buffer
			smma.Release()
		}
	}

	// if buf != nil it is not used by any message so we can re-use it for the next run
	if smma.buf == nil {
		// allocate memory for reference counters together with reception buffer
		if b, _ := sharedBufPool.Get().(*sharedMessageMemoryAllocatorBuf); b != nil && len(b.data) == smma.maxSize {
			smma.buf = b
		} else {
			smma.buf = &sharedMessageMemoryAllocatorBuf{}
			smma.buf.data = make([]byte, smma.maxSize)
		}

		smma.buf.refcnt.Set(1)
	} else {
		// release reference count to couple lifetime to messages
		c := &smma.buf.refcnt
		c.Set(1)
	}

	smma.bufSize = smma.maxSize
	smma.msgContent = nil
	smma.contentsLeft = smma.maxCounters
	return smma.buf.data
}

// Deallocate forces deallocation of buffer.
func (smma *SharedMessageMemoryAllocator) Deallocate() {
	if smma.buf != nil && !smma.buf.refcnt.Sub(1) {
		sharedBufPool.Put(smma.buf)
	}
	smma.Clear()
}

// Release gives up ownership of the buffer. The buffer's lifetime is now
// coupled to the messages constructed on top of it.
func (smma *SharedMessageMemoryAllocator) Release() *sharedMessageMemoryAllocatorBuf {
	b := smma.buf
	smma.Clear()
	return b
}

func (smma *SharedMessageMemoryAllocator) Clear() {
	smma.buf = nil
	smma.bufSize = 0
	smma.msgContent = nil
	smma.contentsLeft = 0
}

func (smma *SharedMessageMemoryAllocator) IncRef() {
	smma.buf.refcnt.Add(1)
}

// SharedMessageMemoryAllocatorCallDecRef releases a reference to a buffer.
// It is the MsgFreeFn of the zero-copy messages; hint is the result of
// Buffer().
func SharedMessageMemoryAllocatorCallDecRef(data []byte, hint any) {
	base.ZmqAssert(hint != nil)
	buf := hint.(*sharedMessageMemoryAllocatorBuf)
	base.ZmqAssert(buf != nil)
	c := &buf.refcnt

	if !c.Sub(1) {
		sharedBufPool.Put(buf)
	}
}

func (smma *SharedMessageMemoryAllocator) Size() int {
	return smma.bufSize
}

// Data returns pointer to the first message data byte: the reception buffer,
// whose first Size() bytes are the ones in use.
func (smma *SharedMessageMemoryAllocator) Data() []byte {
	return smma.buf.data
}

// Buffer returns the block itself (nil when there is none), to be passed as
// the hint of
// SharedMessageMemoryAllocatorCallDecRef.
func (smma *SharedMessageMemoryAllocator) Buffer() *sharedMessageMemoryAllocatorBuf {
	return smma.buf
}

func (smma *SharedMessageMemoryAllocator) Resize(newSize int) {
	smma.bufSize = newSize
}

// ProvideContent returns the MsgContent to be used by the next zero-copy
// message (nil when there is no buffer), for a message of size bytes: nil
// too when it is too small to be a zero-copy message (Msg copies it and
// ignores the MsgContent).
func (smma *SharedMessageMemoryAllocator) ProvideContent(size int) *core.MsgContent {
	//  Once all the MsgContent of the block were handed out, the message
	//  gets nil and allocates its own.
	if smma.contentsLeft == 0 || size < core.MsgMaxVsmSize {
		return nil
	}
	if len(smma.msgContent) == 0 {
		smma.msgContent = make([]core.MsgContent, min(contentChunk, smma.contentsLeft))
	}
	return &smma.msgContent[0]
}

func (smma *SharedMessageMemoryAllocator) AdvanceContent() {
	//  The message got its own MsgContent when there was none left.
	if len(smma.msgContent) != 0 {
		smma.msgContent = smma.msgContent[1:]
		smma.contentsLeft--
	}
}
