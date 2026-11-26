package codec

import (
	"github.com/samlee-dev/gozeromq/internal/core"
)

// IDecoder is the interface implemented by message decoders.
type IDecoder interface {
	Delete()

	//  Returns a buffer to be filled with binary data: *data is a slice of
	//  length *size.
	GetBuffer(data *[]byte, size *int)

	ResizeBuffer(newSize int)

	//  Decodes data.
	//  When a message is decoded, 1 is returned.
	//  When the decoder needs more data, 0 is returned.
	//  On error, -1 is returned with the error.
	//  The number of bytes of data that were used is stored to *processed.
	//
	//  The decoders compare the address of data with their own read
	//  position (the caller may have been told by GetBuffer to read directly
	//  into the message), and V2Decoder builds messages that point into
	//  data. So the data read into the slice returned by GetBuffer must be
	//  passed as that same slice (not a copy), re-sliced from the first byte
	//  that was not processed yet up to the last byte received.
	Decode(data []byte, processed *int) (int, error)

	Msg() *core.Msg
}
