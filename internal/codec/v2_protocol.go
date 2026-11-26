package codec

// V2Protocol groups the constants of the ZMTP/2.0 transport protocol.
type V2Protocol struct{}

// Message flags.
const (
	V2ProtocolMoreFlag    = 1
	V2ProtocolLargeFlag   = 2
	V2ProtocolCommandFlag = 4
)
