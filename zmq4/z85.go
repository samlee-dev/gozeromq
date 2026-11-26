// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import "github.com/samlee-dev/gozeromq/internal/utils"

// Z85encode encodes data, whose length must be a multiple of 4, in the Z85
// text format (ZeroMQ RFC 32): 5 characters for every 4 bytes. It panics
// when the length is not a multiple of 4.
func Z85encode(data string) string {
	if len(data)%4 != 0 {
		panic("Z85encode: Length of data not a multiple of 4")
	}
	s, _ := utils.ZmqZ85Encode([]byte(data))
	return s
}

// Z85decode decodes a Z85 string, whose length must be a multiple of 5,
// into 4 bytes for every 5 characters. It panics when the length is not a
// multiple of 5. The input ends at its first zero byte, if any. Decoding
// stops at the first invalid character: the bytes that could not be
// decoded are left zero; no error is reported.
func Z85decode(s string) string {
	if len(s)%5 != 0 {
		panic("Z85decode: Length of Z85 string not a multiple of 5")
	}
	dest := make([]byte, 4*len(s)/5)
	utils.ZmqZ85DecodeInto(dest, s)
	return string(dest)
}

// NewCurveKeypair returns a new CURVE key pair, each key in Z85 (40
// characters).
func NewCurveKeypair() (z85PublicKey, z85SecretKey string, err error) {
	pub, sec, rc := utils.ZmqCurveKeypair()
	if rc != 0 {
		return "", "", Errno(0)
	}
	return pub, sec, nil
}

// AuthCurvePublic returns the public CURVE key, in Z85, that goes with the
// secret key z85SecretKey (also in Z85).
func AuthCurvePublic(z85SecretKey string) (z85PublicKey string, err error) {
	pub, err := utils.ZmqCurvePublic(z85SecretKey)
	if err != nil {
		return "", errget(err)
	}
	return pub, nil
}
