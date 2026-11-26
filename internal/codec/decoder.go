package codec

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// DecoderAllocator is the buffer allocator policy of DecoderBase,
// implemented by CSingleAllocator and SharedMessageMemoryAllocator.
type DecoderAllocator interface {
	Delete()
	Allocate() []byte
	Deallocate()
	Size() int
	Resize(newSize int)
}

// DecoderBase is the helper embedded by decoders that know the amount of data to read
// in advance at any moment. Knowing the amount in advance is a property
// of the protocol used. 0MQ framing protocol is based size-prefixed
// paradigm, which qualifies it to be parsed by this type.
// On the other hand, XML-based transports (like XMPP or SOAP) don't allow
// for knowing the size of data to read in advance and should use different
// decoding algorithms.
//
// DecoderBase implements the state machine that parses the incoming buffer.
// The embedding decoder implements the individual state machine actions, as
// method values.
//
// Buffer management is done by the allocator policy A, a pointer type
// (*CSingleAllocator, *SharedMessageMemoryAllocator).
type DecoderBase[A DecoderAllocator] struct {
	//  Next step. If set to nil, it means that associated data stream
	//  is dead. Note that there can be still data in the process in such
	//  case.
	next func(data []byte) (int, error)

	//  Where to store the read data. The length of the slice is always
	//  toRead.
	readPos []byte

	//  How much data to read before taking next step.
	toRead int

	//  The duffer for data to decode.
	allocator A
	buf       []byte
}

// CtorDecoderBase initializes the decoder with its allocator. A generic type
// cannot construct its type parameter, so the embedding decoder passes the
// allocator, already constructed with the buffer size.
func (db *DecoderBase[A]) CtorDecoderBase(allocator A) {
	db.next = nil
	db.readPos = nil
	db.toRead = 0
	db.allocator = allocator
	db.buf = db.allocator.Allocate()
}

func (db *DecoderBase[A]) Delete() {
	db.allocator.Deallocate()
	db.allocator.Delete()
}

// GetBuffer returns a buffer to be filled with binary data. The slice stored
// to *data has length *size.
func (db *DecoderBase[A]) GetBuffer(data *[]byte, size *int) {
	db.buf = db.allocator.Allocate()

	//  If we are expected to read large message, we'll opt for zero-
	//  copy, i.e. we'll ask caller to fill the data directly to the
	//  message. Note that subsequent read(s) are non-blocking, thus
	//  each single read reads at most SO_RCVBUF bytes at once not
	//  depending on how large is the chunk returned from here.
	//  As a consequence, large messages being received won't block
	//  other engines running in the same I/O thread for excessive
	//  amounts of time.
	if db.toRead >= db.allocator.Size() {
		*data = db.readPos
		*size = db.toRead
		return
	}

	*data = db.buf
	*size = db.allocator.Size()
}

// Decode processes the data in the buffer previously allocated using
// GetBuffer. The length of data specifies number of bytes
// actually filled into the buffer. Function returns 1 when the
// whole message was decoded or 0 when more data is required.
// On error, -1 is returned with the error.
// Number of bytes processed is returned in bytesUsed.
func (db *DecoderBase[A]) Decode(data []byte, bytesUsed *int) (int, error) {
	size := len(data)
	*bytesUsed = 0

	//  In case of zero-copy simply adjust the pointers, no copying
	//  is required. Also, run the state machine in case all the data
	//  were processed.
	if decoderSamePos(data, db.readPos) {
		base.ZmqAssert(size <= db.toRead)
		db.readPos = db.readPos[size:]
		db.toRead -= size
		*bytesUsed = size

		for db.toRead == 0 {
			rc, err := db.next(data[*bytesUsed:])
			if rc != 0 {
				return rc, err
			}
		}
		return 0, nil
	}

	for *bytesUsed < size {
		//  Copy the data from buffer to the message.
		toCopy := min(db.toRead, size-*bytesUsed)
		// Only copy when destination address is different from the
		// current address in the buffer.
		if !decoderSamePos(db.readPos, data[*bytesUsed:]) {
			copy(db.readPos, data[*bytesUsed:*bytesUsed+toCopy])
		}

		db.readPos = db.readPos[toCopy:]
		db.toRead -= toCopy
		*bytesUsed += toCopy
		//  Try to get more space in the message to fill in.
		//  If none is available, return.
		for db.toRead == 0 {
			// pass current address in the buffer
			rc, err := db.next(data[*bytesUsed:])
			if rc != 0 {
				return rc, err
			}
		}
	}

	return 0, nil
}

func (db *DecoderBase[A]) ResizeBuffer(newSize int) {
	db.allocator.Resize(newSize)
}

// NextStep should be called from the embedding decoder to read data
// from the buffer and schedule next state machine action.
//
// readPos is where to store the data; its length is the number of bytes to
// read. next is the next state machine action: it is called with the current address in the buffer, i.e. the part of the data
// passed to Decode that was not used yet, and returns the error as its
// second result. Action should return false if it is unable to push the
// data to the system.
func (db *DecoderBase[A]) NextStep(readPos []byte, next func(data []byte) (int, error)) {
	db.readPos = readPos
	db.toRead = len(readPos)
	db.next = next
}

func (db *DecoderBase[A]) GetAllocator() A {
	return db.allocator
}

// decoderSamePos tells whether the two slices start at the same address.
// Decode only relies on it when neither of the slices is empty.
func decoderSamePos(a []byte, b []byte) bool {
	return len(a) != 0 && len(b) != 0 && &a[0] == &b[0]
}
