// Stands in for libsodium: these are the libsodium functions and constants
// the CURVE code needs, with the same names and the same calling
// conventions, implemented with golang.org/x/crypto.
//
// Buffers are slices whose length is the mlen / clen argument of the C
// function. All functions return 0 on success and -1 on failure, like
// libsodium. Output and input may overlap.

package sodium

import (
	"crypto/rand"

	"github.com/samlee-dev/gozeromq/internal/base"

	"golang.org/x/crypto/curve25519"
	"golang.org/x/crypto/nacl/box"
	"golang.org/x/crypto/nacl/secretbox"
)

const (
	Crypto_box_PUBLICKEYBYTES = 32
	Crypto_box_SECRETKEYBYTES = 32
	Crypto_box_BEFORENMBYTES  = 32
	Crypto_box_NONCEBYTES     = 24
	Crypto_box_ZEROBYTES      = 32
	Crypto_box_BOXZEROBYTES   = 16
	Crypto_box_MACBYTES       = 16

	Crypto_secretbox_KEYBYTES     = 32
	Crypto_secretbox_NONCEBYTES   = 24
	Crypto_secretbox_ZEROBYTES    = 32
	Crypto_secretbox_BOXZEROBYTES = 16
	crypto_secretbox_MACBYTES     = 16
)

// SodiumInit implements sodium_init.
func SodiumInit() int {
	return 0
}

// Randombytes implements randombytes: fills buf with random bytes.
func Randombytes(buf []byte) {
	_, err := rand.Read(buf)
	base.ZmqAssert(err == nil)
}

// CryptoBoxKeypair implements crypto_box_keypair.
func CryptoBoxKeypair(pk []byte, sk []byte) int {
	publicKey, privateKey, err := box.GenerateKey(rand.Reader)
	if err != nil {
		return -1
	}
	copy(pk, publicKey[:])
	copy(sk, privateKey[:])
	return 0
}

// CryptoScalarmultBase implements crypto_scalarmult_base: computes the public
// key q of the secret key n.
func CryptoScalarmultBase(q []byte, n []byte) int {
	res, err := curve25519.X25519(n[:32], curve25519.Basepoint)
	if err != nil {
		return -1
	}
	copy(q, res)
	return 0
}

// CryptoBoxBeforenm implements crypto_box_beforenm: precomputes the shared key
// k of the public key pk and the secret key sk. Like libsodium (whose
// crypto_scalarmult fails when the shared secret is all zeros), it returns
// -1 when pk is a point of small order, e.g. an all-zero key.
func CryptoBoxBeforenm(k []byte, pk []byte, sk []byte) int {
	var sharedKey, peersPublicKey, privateKey [32]byte
	copy(peersPublicKey[:], pk)
	copy(privateKey[:], sk)
	if _, err := curve25519.X25519(privateKey[:], peersPublicKey[:]); err != nil {
		return -1
	}
	box.Precompute(&sharedKey, &peersPublicKey, &privateKey)
	copy(k, sharedKey[:])
	return 0
}

// CryptoBoxAfternm implements crypto_box_afternm. m starts with
// crypto_box_ZEROBYTES zero bytes; c has the same length as m and starts
// with crypto_box_BOXZEROBYTES zero bytes.
func CryptoBoxAfternm(c []byte, m []byte, n []byte, k []byte) int {
	if len(m) < Crypto_box_ZEROBYTES || len(c) < len(m) {
		return -1
	}
	var nonce [24]byte
	var sharedKey [32]byte
	copy(nonce[:], n)
	copy(sharedKey[:], k)
	sealed := box.SealAfterPrecomputation(nil, m[Crypto_box_ZEROBYTES:], &nonce, &sharedKey)
	clear(c[:Crypto_box_BOXZEROBYTES])
	copy(c[Crypto_box_BOXZEROBYTES:], sealed)
	return 0
}

// CryptoBoxOpenAfternm implements crypto_box_open_afternm. c starts with
// crypto_box_BOXZEROBYTES zero bytes; m has the same length as c and starts
// with crypto_box_ZEROBYTES zero bytes.
func CryptoBoxOpenAfternm(m []byte, c []byte, n []byte, k []byte) int {
	if len(c) < Crypto_box_ZEROBYTES || len(m) < len(c) {
		return -1
	}
	var nonce [24]byte
	var sharedKey [32]byte
	copy(nonce[:], n)
	copy(sharedKey[:], k)
	opened, ok := box.OpenAfterPrecomputation(nil, c[Crypto_box_BOXZEROBYTES:], &nonce, &sharedKey)
	if !ok {
		return -1
	}
	clear(m[:Crypto_box_ZEROBYTES])
	copy(m[Crypto_box_ZEROBYTES:], opened)
	return 0
}

// CryptoBox implements crypto_box (the padded NaCl interface).
func CryptoBox(c []byte, m []byte, n []byte, pk []byte, sk []byte) int {
	var k [Crypto_box_BEFORENMBYTES]byte
	if CryptoBoxBeforenm(k[:], pk, sk) != 0 {
		return -1
	}
	return CryptoBoxAfternm(c, m, n, k[:])
}

// CryptoBoxOpen implements crypto_box_open (the padded NaCl interface).
func CryptoBoxOpen(m []byte, c []byte, n []byte, pk []byte, sk []byte) int {
	var k [Crypto_box_BEFORENMBYTES]byte
	if CryptoBoxBeforenm(k[:], pk, sk) != 0 {
		return -1
	}
	return CryptoBoxOpenAfternm(m, c, n, k[:])
}

// CryptoBoxEasyAfternm implements crypto_box_easy_afternm: no padding, c is
// crypto_box_MACBYTES longer than m.
func CryptoBoxEasyAfternm(c []byte, m []byte, n []byte, k []byte) int {
	if len(c) < len(m)+Crypto_box_MACBYTES {
		return -1
	}
	var nonce [24]byte
	var sharedKey [32]byte
	copy(nonce[:], n)
	copy(sharedKey[:], k)
	sealed := box.SealAfterPrecomputation(nil, m, &nonce, &sharedKey)
	copy(c, sealed)
	return 0
}

// CryptoBoxOpenEasyAfternm implements crypto_box_open_easy_afternm: no padding,
// m is crypto_box_MACBYTES shorter than c.
func CryptoBoxOpenEasyAfternm(m []byte, c []byte, n []byte, k []byte) int {
	if len(c) < Crypto_box_MACBYTES || len(m) < len(c)-Crypto_box_MACBYTES {
		return -1
	}
	var nonce [24]byte
	var sharedKey [32]byte
	copy(nonce[:], n)
	copy(sharedKey[:], k)
	opened, ok := box.OpenAfterPrecomputation(nil, c, &nonce, &sharedKey)
	if !ok {
		return -1
	}
	copy(m, opened)
	return 0
}

// CryptoSecretbox implements crypto_secretbox (the padded NaCl interface): m
// starts with crypto_secretbox_ZEROBYTES zero bytes; c has the same length
// and starts with crypto_secretbox_BOXZEROBYTES zero bytes.
func CryptoSecretbox(c []byte, m []byte, n []byte, k []byte) int {
	if len(m) < Crypto_secretbox_ZEROBYTES || len(c) < len(m) {
		return -1
	}
	var nonce [24]byte
	var key [32]byte
	copy(nonce[:], n)
	copy(key[:], k)
	sealed := secretbox.Seal(nil, m[Crypto_secretbox_ZEROBYTES:], &nonce, &key)
	clear(c[:Crypto_secretbox_BOXZEROBYTES])
	copy(c[Crypto_secretbox_BOXZEROBYTES:], sealed)
	return 0
}

// CryptoSecretboxOpen implements crypto_secretbox_open (the padded NaCl
// interface).
func CryptoSecretboxOpen(m []byte, c []byte, n []byte, k []byte) int {
	if len(c) < Crypto_secretbox_ZEROBYTES || len(m) < len(c) {
		return -1
	}
	var nonce [24]byte
	var key [32]byte
	copy(nonce[:], n)
	copy(key[:], k)
	opened, ok := secretbox.Open(nil, c[Crypto_secretbox_BOXZEROBYTES:], &nonce, &key)
	if !ok {
		return -1
	}
	clear(m[:Crypto_secretbox_ZEROBYTES])
	copy(m[Crypto_secretbox_ZEROBYTES:], opened)
	return 0
}
