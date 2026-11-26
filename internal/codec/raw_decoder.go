package codec

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// RawDecoder is the decoder for raw (unframed) streams. It implements
// IDecoder: each batch of received data becomes one message.
type RawDecoder struct {
	inProgress core.Msg

	allocator SharedMessageMemoryAllocator
}

func NewRawDecoder(bufsize int) *RawDecoder {
	rd := &RawDecoder{}
	rd.CtorRawDecoder(bufsize)
	return rd
}

func (rd *RawDecoder) CtorRawDecoder(bufsize int) {
	rd.allocator.CtorSharedMessageMemoryAllocatorMaxMessages(bufsize, 1)
	rc := rd.inProgress.Init()
	base.ErrnoAssert(rc == 0, nil)
}

func (rd *RawDecoder) Delete() {
	base.NoError(rd.inProgress.Close())

	rd.allocator.Delete()
}

//  IDecoder interface.

func (rd *RawDecoder) GetBuffer(data *[]byte, size *int) {
	*data = rd.allocator.Allocate()
	*size = rd.allocator.Size()
}

func (rd *RawDecoder) Decode(data []byte, bytesUsed *int) (int, error) {
	err := rd.inProgress.InitWithData(data,
		SharedMessageMemoryAllocatorCallDecRef,
		rd.allocator.Buffer(), rd.allocator.ProvideContent(len(data)))

	// if the buffer serves as memory for a zero-copy message, release it
	// and allocate a new buffer in GetBuffer for the next decode
	if rd.inProgress.IsZcmsg() {
		rd.allocator.AdvanceContent()
		rd.allocator.Release()
	}

	base.NoError(err)
	*bytesUsed = len(data)
	return 1, nil
}

func (rd *RawDecoder) Msg() *core.Msg {
	return &rd.inProgress
}

func (rd *RawDecoder) ResizeBuffer(newSize int) {
}
