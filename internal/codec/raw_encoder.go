package codec

// RawEncoder is the encoder for raw (unframed) streams.
// Converts messages into data batches.
type RawEncoder struct {
	EncoderBase

	//  The state machine actions as method values, made once: a method
	//  value made at each step is an allocation.
	stepRawMessageReady func()
}

func NewRawEncoder(bufsize int) *RawEncoder {
	re := &RawEncoder{}
	re.CtorRawEncoder(bufsize)
	return re
}

func (re *RawEncoder) CtorRawEncoder(bufsize int) {
	re.stepRawMessageReady = re.RawMessageReady
	re.EncoderBase.CtorEncoderBase(bufsize)
	//  Write 0 bytes to the batch and go to MessageReady state.
	re.NextStep(nil, re.stepRawMessageReady, true)
}

func (re *RawEncoder) Delete() {
	re.EncoderBase.Delete()
}

func (re *RawEncoder) RawMessageReady() {
	re.NextStep(re.InProgress().Data(), re.stepRawMessageReady, true)
}
