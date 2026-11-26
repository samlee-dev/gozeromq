package codec

import (
	"github.com/samlee-dev/gozeromq/internal/core"
)

// IEncoder is the interface implemented by message encoders.
type IEncoder interface {
	Delete()

	//  The function returns a batch of binary data. The data
	//  are filled to a supplied buffer. If no buffer is supplied (*data
	//  is nil) encoder will provide buffer of its own.
	//  Function returns 0 when a new message is required.
	//
	//  If *data is not nil, size is the number of bytes that can be filled
	//  in it: the encoder writes to (*data)[:size], so size must not exceed
	//  cap (*data), but it may exceed len (*data). If *data is nil, size is
	//  ignored and *data is set to a slice of the encoder's own buffer, or
	//  directly to the body of the message being encoded (zero-copy).
	//  On return *data is the slice holding the batch: its length is the
	//  returned value (the bytes that follow it, up to its capacity, are
	//  the rest of the buffer). Only when there is no message in progress
	//  on entry, 0 is returned and *data is left as it was (nil stays nil).
	//
	//  Hence a caller that appends a batch to the n bytes it already got in
	//  buf passes the slice buf[n:n], which is nil when buf is nil, and then uses
	//  buf[:n + returned value].
	Encode(data *[]byte, size int) int

	//  Load a new message into encoder.
	LoadMsg(msg *core.Msg)
}
