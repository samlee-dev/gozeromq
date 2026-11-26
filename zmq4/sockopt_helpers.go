// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"bytes"
	"encoding/binary"
	"time"

	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// Helpers for the socket option getters and setters. Each of them returns
// ErrorSocketClosed (and the zero value) on a closed socket, retries on
// EINTR, and returns the zero value with an Errno when the option call
// fails. Values are in native byte order.

// checkOpen returns ErrorSocketClosed when the socket is closed, nil otherwise.
func (soc *Socket) checkOpen() error {
	if !soc.opened {
		return ErrorSocketClosed
	}
	return nil
}

// setRaw sets option to value as is (nil is a C NULL, length 0).
func (soc *Socket) setRaw(option int, value []byte) error {
	if !soc.opened {
		return ErrorSocketClosed
	}
	return soc.call(func(s *core.SocketBase) error { return zmq.ZmqSetsockopt(s, option, value) })
}

// getRaw reads option into a buffer of size bytes and returns the bytes reported.
func (soc *Socket) getRaw(option int, size int) ([]byte, error) {
	if !soc.opened {
		return nil, ErrorSocketClosed
	}
	buf := make([]byte, size)
	n := size
	err := soc.call(func(s *core.SocketBase) error {
		n = size
		return zmq.ZmqGetsockopt(s, option, buf, &n)
	})
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// setInt sets a C int option; value is truncated to 32 bits.
func (soc *Socket) setInt(option int, value int) error {
	var b [4]byte
	binary.NativeEndian.PutUint32(b[:], uint32(int32(value)))
	return soc.setRaw(option, b[:])
}

// getInt reads a C int option (signed 32 bits).
func (soc *Socket) getInt(option int) (int, error) {
	if !soc.opened {
		return 0, ErrorSocketClosed
	}
	var b [4]byte
	n := len(b)
	err := soc.call(func(s *core.SocketBase) error {
		n = len(b)
		return zmq.ZmqGetsockopt(s, option, b[:], &n)
	})
	if err != nil {
		return 0, err
	}
	return int(int32(binary.NativeEndian.Uint32(padTo(b[:n], 4)))), nil
}

// setInt64 sets an int64_t option.
func (soc *Socket) setInt64(option int, value int64) error {
	var b [8]byte
	binary.NativeEndian.PutUint64(b[:], uint64(value))
	return soc.setRaw(option, b[:])
}

// getInt64 reads an int64_t option.
func (soc *Socket) getInt64(option int) (int64, error) {
	v, err := soc.getUint64(option)
	return int64(v), err
}

// setUint64 sets a uint64_t option.
func (soc *Socket) setUint64(option int, value uint64) error {
	var b [8]byte
	binary.NativeEndian.PutUint64(b[:], value)
	return soc.setRaw(option, b[:])
}

// getUint64 reads a uint64_t option (also usable for an 8-byte handle, e.g. the Windows ZMQ_FD).
func (soc *Socket) getUint64(option int) (uint64, error) {
	b, err := soc.getRaw(option, 8)
	if err != nil {
		return 0, err
	}
	return binary.NativeEndian.Uint64(padTo(b, 8)), nil
}

// setBool sets a C int option to 1 for true, 0 for false.
func (soc *Socket) setBool(option int, value bool) error {
	if value {
		return soc.setInt(option, 1)
	}
	return soc.setInt(option, 0)
}

// getBool reads a C int option as a bool (value != 0; false on error).
func (soc *Socket) getBool(option int) (bool, error) {
	v, err := soc.getInt(option)
	return v != 0, err
}

// setMs sets a C int option in milliseconds from d (truncated toward zero).
func (soc *Socket) setMs(option int, d time.Duration) error {
	return soc.setInt(option, int(d/time.Millisecond))
}

// getMs reads a C int option in milliseconds as a Duration (-1 reads as -1ms).
func (soc *Socket) getMs(option int) (time.Duration, error) {
	v, err := soc.getInt(option)
	if err != nil {
		return 0, err
	}
	return time.Duration(v) * time.Millisecond, nil
}

// setMsInf is setMs where time.Duration(-1) means infinite and is sent as -1.
func (soc *Socket) setMsInf(option int, d time.Duration) error {
	if d == -1 {
		return soc.setInt(option, -1)
	}
	return soc.setMs(option, d)
}

// getMsInf is getMs where a negative stored value reads as time.Duration(-1) (infinite).
func (soc *Socket) getMsInf(option int) (time.Duration, error) {
	v, err := soc.getInt(option)
	if err != nil {
		return 0, err
	}
	if v < 0 {
		return -1, nil
	}
	return time.Duration(v) * time.Millisecond, nil
}

// setString sets a binary/string option to the bytes of value; "" is a non-NULL empty value.
func (soc *Socket) setString(option int, value string) error {
	b := make([]byte, len(value))
	copy(b, value)
	return soc.setRaw(option, b)
}

// setStringOrNull is setString, except that "" is passed as NULL (clears the option).
func (soc *Socket) setStringOrNull(option int, value string) error {
	if value == "" {
		return soc.setRaw(option, nil)
	}
	return soc.setString(option, value)
}

// getString reads a string option with a buffer of size bytes and removes all trailing zero bytes (use 41 for a Z85 key).
func (soc *Socket) getString(option int, size int) (string, error) {
	b, err := soc.getRaw(option, size)
	if err != nil {
		return "", err
	}
	return string(bytes.TrimRight(b, "\x00")), nil
}

// getKeyRaw reads a binary option (e.g. a 32-byte CURVE key) with a 32-byte buffer, untrimmed.
func (soc *Socket) getKeyRaw(option int) (string, error) {
	b, err := soc.getRaw(option, 32)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// padTo returns b extended with zero bytes to n bytes when it is shorter.
func padTo(b []byte, n int) []byte {
	if len(b) >= n {
		return b
	}
	p := make([]byte, n)
	copy(p, b)
	return p
}
