package codec

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// EncoderBase is the helper embedded by encoders. It implements the state
// machine that fills the outgoing buffer. The embedding encoders implement
// the individual state machine actions, as method values.
type EncoderBase struct {
	//  Where to get the data to write from. The length of the slice is
	//  always toWrite.
	writePos []byte

	//  How much data to write before next step should be executed.
	toWrite int

	//  Next step. If set to nil, it means that associated data stream
	//  is dead.
	next func()

	newMsgFlag bool

	//  The buffer for encoded data.
	bufSize int
	buf     []byte

	inProgress *core.Msg
}

func (eb *EncoderBase) CtorEncoderBase(bufsize int) {
	eb.writePos = nil
	eb.toWrite = 0
	eb.next = nil
	eb.newMsgFlag = false
	eb.bufSize = bufsize
	eb.buf = make([]byte, bufsize)
	eb.inProgress = nil
}

func (eb *EncoderBase) Delete() {
	eb.buf = nil
}

// Encode returns a batch of binary data. The data
// are filled to a supplied buffer. If no buffer is supplied (*data
// is nil) decoder object will provide buffer of its own.
//
// See IEncoder for the meaning of the data and size arguments: on return
// *data has the returned length.
func (eb *EncoderBase) Encode(data *[]byte, size int) int {
	var buffer []byte
	var buffersize int
	if *data == nil {
		buffer = eb.buf
		buffersize = eb.bufSize
	} else {
		buffer = (*data)[:size]
		buffersize = size
	}

	if eb.InProgress() == nil {
		return 0
	}

	pos := 0
	for pos < buffersize {
		//  If there are no more data to return, run the state machine.
		//  If there are still no data, return what we already have
		//  in the buffer.
		if eb.toWrite == 0 {
			if eb.newMsgFlag {
				err := eb.inProgress.Close()
				base.NoError(err)
				rc := eb.inProgress.Init()
				base.ErrnoAssert(rc == 0, err)
				eb.inProgress = nil
				break
			}
			eb.next()
		}

		//  If there are no data in the buffer yet and we are able to
		//  fill whole buffer in a single go, let's use zero-copy.
		//  There's no disadvantage to it as we cannot stuck multiple
		//  messages into the buffer anyway. Note that subsequent
		//  write(s) are non-blocking, thus each single write writes
		//  at most SO_SNDBUF bytes at once not depending on how large
		//  is the chunk returned from here.
		//  As a consequence, large messages being sent won't block
		//  other engines running in the same I/O thread for excessive
		//  amounts of time.
		if pos == 0 && *data == nil && eb.toWrite >= buffersize {
			*data = eb.writePos
			pos = eb.toWrite
			eb.writePos = nil
			eb.toWrite = 0
			return pos
		}

		//  Copy data to the buffer. If the buffer is full, return.
		toCopy := min(eb.toWrite, buffersize-pos)
		copy(buffer[pos:], eb.writePos[:toCopy])
		pos += toCopy
		eb.writePos = eb.writePos[toCopy:]
		eb.toWrite -= toCopy
	}

	*data = buffer[:pos]
	return pos
}

func (eb *EncoderBase) LoadMsg(msg *core.Msg) {
	base.ZmqAssert(eb.InProgress() == nil)
	eb.inProgress = msg
	eb.next()
}

// NextStep should be called from the embedding encoder to write the data
// to the buffer and schedule next state machine action.
//
// writePos is the data to write; its length is the number of bytes to
// write. next is the next state machine action.
func (eb *EncoderBase) NextStep(writePos []byte, next func(), newMsgFlag bool) {
	eb.writePos = writePos
	eb.toWrite = len(writePos)
	eb.next = next
	eb.newMsgFlag = newMsgFlag
}

func (eb *EncoderBase) InProgress() *core.Msg {
	return eb.inProgress
}
