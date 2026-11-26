package utils

import (
	"math"
	"strings"
	"time"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sodium"
)

func ZmqSleep(seconds int) {
	//  sleep (seconds_)
	time.Sleep(time.Duration(uint32(seconds)) * time.Second)
}

// ZmqStopwatchStart returns the watch, the void * handle of the C API.
func ZmqStopwatchStart() *uint64 {
	watch := new(uint64)
	*watch = base.ClockNowUs()
	return watch
}

func ZmqStopwatchIntermediate(watch *uint64) uint64 {
	end := base.ClockNowUs()
	start := *watch
	return end - start
}

func ZmqStopwatchStop(watch *uint64) uint64 {
	res := ZmqStopwatchIntermediate(watch)
	//  free (watch_) is left to the garbage collector.
	return res
}

func ZmqThreadstart(func_ base.ThreadFn, arg any) *base.Thread {
	thread := &base.Thread{}
	thread.CtorThread()
	thread.Start(func_, arg, "ZMQapp")
	return thread
}

func ZmqThreadclose(thread *base.Thread) {
	pThread := thread
	pThread.Stop()
	pThread = nil
}

//  Z85 codec, taken from 0MQ RFC project, implements RFC32 Z85 encoding

// Maps base 256 to base 85
const zmqUtilsEncoder = "0123456789" +
	"abcdefghij" +
	"klmnopqrst" +
	"uvwxyzABCD" +
	"EFGHIJKLMN" +
	"OPQRSTUVWX" +
	"YZ.-:+=^!/" +
	"*?&<>()[]{" +
	"}@%$#"

// Maps base 85 to base 256
// We chop off lower 32 and higher 128 ranges
// 0xFF denotes invalid characters within this range
var zmqUtilsDecoder = [96]uint8{
	0xFF, 0x44, 0xFF, 0x54, 0x53, 0x52, 0x48, 0xFF, 0x4B, 0x4C, 0x46, 0x41,
	0xFF, 0x3F, 0x3E, 0x45, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
	0x08, 0x09, 0x40, 0xFF, 0x49, 0x42, 0x4A, 0x47, 0x51, 0x24, 0x25, 0x26,
	0x27, 0x28, 0x29, 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F, 0x30, 0x31, 0x32,
	0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3A, 0x3B, 0x3C, 0x3D, 0x4D,
	0xFF, 0x4E, 0x43, 0xFF, 0xFF, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10,
	0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C,
	0x1D, 0x1E, 0x1F, 0x20, 0x21, 0x22, 0x23, 0x4F, 0xFF, 0x50, 0xFF, 0xFF}

//  --------------------------------------------------------------------------
//  Encode a binary frame as a string; destination string MUST be at least
//  size * 5 / 4 bytes long plus 1 byte for the null terminator. Returns
//  dest. Size must be a multiple of 4.
//  Returns EINVAL for invalid input.

// ZmqZ85Encode returns the destination string instead of filling a buffer of
// the caller, or EINVAL. The empty frame encodes as "".
func ZmqZ85Encode(data []byte) (string, error) {
	size := uint(len(data))
	if size%4 != 0 {
		return "", base.EINVAL
	}
	destBuf := make([]byte, size*5/4)
	var charNbr uint = 0
	var byteNbr uint = 0
	var value uint32 = 0
	for byteNbr < size {
		//  Accumulate value in base 256 (binary)
		value = value*256 + uint32(data[byteNbr])
		byteNbr++
		if byteNbr%4 == 0 {
			//  Output value in base 85
			var divisor uint32 = 85 * 85 * 85 * 85
			for divisor != 0 {
				destBuf[charNbr] = zmqUtilsEncoder[value/divisor%85]
				charNbr++
				divisor /= 85
			}
			value = 0
		}
	}
	base.ZmqAssert(charNbr == size*5/4)
	return string(destBuf), nil
}

//  --------------------------------------------------------------------------
//  Decode an encoded string into a binary frame; dest must be at least
//  strlen (string) * 4 / 5 bytes long. Returns dest. strlen (string)
//  must be a multiple of 5.
//  Returns EINVAL for invalid input.

// ZmqZ85DecodeInto fills the buffer of the caller, which keeps the frames
// decoded before an invalid character was met, and returns it, or EINVAL.
//
// string_ is read as a C string: it ends at its first zero byte, if any.
func ZmqZ85DecodeInto(dest []byte, string_ string) ([]byte, error) {
	var byteNbr uint = 0
	var charNbr uint = 0
	var value uint32 = 0
	srcLen := uint(zmqUtilsStrlen(string_))

	if srcLen < 5 || srcLen%5 != 0 {
		goto errorInval
	}

	for charNbr < srcLen {
		//  Accumulate value in base 85
		if math.MaxUint32/85 < value {
			//  Invalid z85 encoding, represented value exceeds 0xffffffff
			goto errorInval
		}
		value *= 85
		index := uint8(string_[charNbr] - 32)
		charNbr++
		if uint(index) >= uint(len(zmqUtilsDecoder)) {
			//  Invalid z85 encoding, character outside range
			goto errorInval
		}
		summand := uint32(zmqUtilsDecoder[index])
		if summand == 0xFF || summand > (math.MaxUint32-value) {
			//  Invalid z85 encoding, invalid character or represented value exceeds 0xffffffff
			goto errorInval
		}
		value += summand
		if charNbr%5 == 0 {
			//  Output value in base 256
			var divisor uint32 = 256 * 256 * 256
			for divisor != 0 {
				dest[byteNbr] = byte(value / divisor % 256)
				byteNbr++
				divisor /= 256
			}
			value = 0
		}
	}
	if charNbr%5 != 0 {
		goto errorInval
	}
	base.ZmqAssert(byteNbr == srcLen*4/5)
	return dest, nil

errorInval:
	return nil, base.EINVAL
}

// ZmqZ85Decode is zmq_z85_decode for a caller that has no destination
// buffer: it returns a new one of strlen (string) * 4 / 5 bytes, or EINVAL
// for invalid input.
func ZmqZ85Decode(s string) ([]byte, error) {
	return ZmqZ85DecodeInto(make([]byte, zmqUtilsStrlen(s)*4/5), s)
}

// zmqUtilsStrlen returns the C string length of string_: a Go string is not
// zero-terminated, but may hold the terminating zero of the C string it was
// made from.
func zmqUtilsStrlen(string_ string) int {
	if length := strings.IndexByte(string_, 0); length != -1 {
		return length
	}
	return len(string_)
}

//  --------------------------------------------------------------------------
//  Generate a public/private keypair with libsodium.
//  Generated keys will be 40 byte z85-encoded strings.
//  Returns 0 on success, -1 on failure, setting errno.
//  Sets errno = ENOTSUP in the absence of a CURVE library.

// ZmqCurveKeypair returns the keys and the result of
// crypto_box_keypair (0 on success).
func ZmqCurveKeypair() (z85PublicKey string, z85SecretKey string, rc int) {
	var publicKey [32]uint8
	var secretKey [32]uint8

	base.RandomOpen()

	res := sodium.CryptoBoxKeypair(publicKey[:], secretKey[:])
	z85PublicKey, _ = ZmqZ85Encode(publicKey[:])
	z85SecretKey, _ = ZmqZ85Encode(secretKey[:])

	base.RandomClose()

	return z85PublicKey, z85SecretKey, res
}

//  --------------------------------------------------------------------------
//  Derive the public key from a private key using libsodium.
//  Derived key will be 40 byte z85-encoded string.
//  Returns 0 on success, -1 on failure, setting errno.
//  Sets errno = ENOTSUP in the absence of a CURVE library.

func ZmqCurvePublic(z85SecretKey string) (string, error) {
	var publicKey [32]uint8
	var secretKey [32]uint8

	base.RandomOpen()

	//  A string of more than 40 characters decodes to more than a key: the
	//  bytes beyond the key are dropped.
	decoded, err := ZmqZ85Decode(z85SecretKey)
	if err != nil {
		return "", err
	}
	copy(secretKey[:], decoded)

	// Return codes are suppressed as none of these can actually fail.
	sodium.CryptoScalarmultBase(publicKey[:], secretKey[:])
	z85PublicKey, _ := ZmqZ85Encode(publicKey[:])

	base.RandomClose()

	return z85PublicKey, nil
}

//  --------------------------------------------------------------------------
//  Initialize a new atomic counter, which is set to zero

func ZmqAtomicCounterNew() *base.AtomicCounter {
	counter := &base.AtomicCounter{}
	return counter
}

//  Se the value of the atomic counter

func ZmqAtomicCounterSet(counter *base.AtomicCounter, value int) {
	counter.Set(uint32(value))
}

//  Increment the atomic counter, and return the old value

func ZmqAtomicCounterInc(counter *base.AtomicCounter) int {
	return int(int32(counter.Add(1)))
}

//  Decrement the atomic counter and return 1 (if counter >= 1), or
//  0 if counter hit zero.

func ZmqAtomicCounterDec(counter *base.AtomicCounter) int {
	if counter.Sub(1) {
		return 1
	}
	return 0
}

//  Return actual value of atomic counter

func ZmqAtomicCounterValue(counter *base.AtomicCounter) int {
	return int(int32(counter.Get()))
}

//  Destroy atomic counter, and set reference to nil

func ZmqAtomicCounterDestroy(counterP **base.AtomicCounter) {
	*counterP = nil
}
