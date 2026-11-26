package curve

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sodium"
)

// CurveClientTools holds the keys of the client side of a CURVE handshake.
//
// Key material is kept in plain byte arrays and slices; it is not zeroed when
// freed.
type CurveClientTools struct {
	//  Our public key (C)
	publicKey [sodium.Crypto_box_PUBLICKEYBYTES]byte

	//  Our secret key (c)
	secretKey [sodium.Crypto_box_SECRETKEYBYTES]byte

	//  Our short-term public key (C')
	cnPublic [sodium.Crypto_box_PUBLICKEYBYTES]byte

	//  Our short-term secret key (c')
	cnSecret [sodium.Crypto_box_SECRETKEYBYTES]byte

	//  Server's public key (S)
	serverKey [sodium.Crypto_box_PUBLICKEYBYTES]byte

	//  Server's short-term public key (S')
	cnServer [sodium.Crypto_box_PUBLICKEYBYTES]byte

	//  Cookie received from server
	cnCookie [16 + 80]byte
}

// CurveClientToolsProduceHello writes a HELLO command into data. It returns
// 0 on success and -1 if the box cannot be created.
func CurveClientToolsProduceHello(data []byte, serverKey []byte, cnNonce uint64, cnPublic []byte, cnSecret []byte) int {
	var helloNonce [sodium.Crypto_box_NONCEBYTES]byte
	helloPlaintext := make([]byte, sodium.Crypto_box_ZEROBYTES+64)
	var helloBox [sodium.Crypto_box_BOXZEROBYTES + 80]byte

	//  Prepare the full nonce
	copy(helloNonce[:], "CurveZMQHELLO---")
	base.PutUint64(helloNonce[16:], cnNonce)

	//  Create Box [64 * %x0](C'->S)
	rc := sodium.CryptoBox(helloBox[:], helloPlaintext,
		helloNonce[:], serverKey, cnSecret)
	if rc == -1 {
		return -1
	}

	hello := data

	copy(hello, "\x05HELLO")
	//  CurveZMQ major and minor version numbers
	copy(hello[6:], "\x01\x00")
	//  Anti-amplification padding
	clear(hello[8 : 8+72])
	//  Client public connection key
	copy(hello[80:], cnPublic[:sodium.Crypto_box_PUBLICKEYBYTES])
	//  Short nonce, prefixed by "CurveZMQHELLO---"
	copy(hello[112:], helloNonce[16:16+8])
	//  Signature, Box [64 * %x0](C'->S)
	copy(hello[120:], helloBox[sodium.Crypto_box_BOXZEROBYTES:sodium.Crypto_box_BOXZEROBYTES+80])

	return 0
}

// CurveClientToolsProcessWelcome opens a WELCOME command, stores the server's
// short-term key and cookie, and precomputes the shared key into cnPrecom.
func CurveClientToolsProcessWelcome(msgData []byte, serverKey []byte, cnSecret []byte, cnServer []byte, cnCookie []byte, cnPrecom []byte) error {
	msgSize := len(msgData)

	if msgSize != 168 {
		return base.EPROTO
	}

	var welcomeNonce [sodium.Crypto_box_NONCEBYTES]byte
	welcomePlaintext := make([]byte, sodium.Crypto_box_ZEROBYTES+128)
	var welcomeBox [sodium.Crypto_box_BOXZEROBYTES + 144]byte

	//  Open Box [S' + cookie](C'->S)
	clear(welcomeBox[:sodium.Crypto_box_BOXZEROBYTES])
	copy(welcomeBox[sodium.Crypto_box_BOXZEROBYTES:], msgData[24:24+144])

	copy(welcomeNonce[:], "WELCOME-")
	copy(welcomeNonce[8:], msgData[8:8+16])

	rc := sodium.CryptoBoxOpen(welcomePlaintext, welcomeBox[:],
		welcomeNonce[:],
		serverKey, cnSecret)
	if rc != 0 {
		return base.EPROTO
	}

	copy(cnServer, welcomePlaintext[sodium.Crypto_box_ZEROBYTES:sodium.Crypto_box_ZEROBYTES+32])
	copy(cnCookie, welcomePlaintext[sodium.Crypto_box_ZEROBYTES+32:sodium.Crypto_box_ZEROBYTES+32+16+80])

	//  Message independent precomputation
	rc = sodium.CryptoBoxBeforenm(cnPrecom, cnServer, cnSecret)
	base.ZmqAssert(rc == 0)

	return nil
}

// CurveClientToolsProduceInitiate writes an INITIATE command carrying
// metadataPlaintext into data. It returns 0 on success and -1 if a box cannot
// be created.
func CurveClientToolsProduceInitiate(data []byte, cnNonce uint64, serverKey []byte, publicKey []byte, secretKey []byte, cnPublic []byte, cnSecret []byte, cnServer []byte, cnCookie []byte, metadataPlaintext []byte) int {
	size := len(data)
	metadataLength := len(metadataPlaintext)

	var vouchNonce [sodium.Crypto_box_NONCEBYTES]byte
	vouchPlaintext := make([]byte, sodium.Crypto_box_ZEROBYTES+64)
	var vouchBox [sodium.Crypto_box_BOXZEROBYTES + 80]byte

	//  Create vouch = Box [C',S](C->S')
	clear(vouchPlaintext[:sodium.Crypto_box_ZEROBYTES])
	copy(vouchPlaintext[sodium.Crypto_box_ZEROBYTES:], cnPublic[:32])
	copy(vouchPlaintext[sodium.Crypto_box_ZEROBYTES+32:], serverKey[:32])

	clear(vouchNonce[:sodium.Crypto_box_NONCEBYTES])
	copy(vouchNonce[:], "VOUCH---")
	sodium.Randombytes(vouchNonce[8 : 8+16])

	rc := sodium.CryptoBox(vouchBox[:], vouchPlaintext,
		vouchNonce[:], cnServer, secretKey)
	if rc == -1 {
		return -1
	}

	var initiateNonce [sodium.Crypto_box_NONCEBYTES]byte
	initiateBox := make([]byte, sodium.Crypto_box_BOXZEROBYTES+144+
		metadataLength)
	initiatePlaintext := make([]byte, sodium.Crypto_box_ZEROBYTES+128+metadataLength)

	//  Create Box [C + vouch + metadata](C'->S')
	clear(initiatePlaintext[:sodium.Crypto_box_ZEROBYTES])

	copy(initiatePlaintext[sodium.Crypto_box_ZEROBYTES:], publicKey[:32])
	copy(initiatePlaintext[sodium.Crypto_box_ZEROBYTES+32:], vouchNonce[8:8+16])
	copy(initiatePlaintext[sodium.Crypto_box_ZEROBYTES+48:],
		vouchBox[sodium.Crypto_box_BOXZEROBYTES:sodium.Crypto_box_BOXZEROBYTES+80])
	if metadataLength != 0 {
		copy(initiatePlaintext[sodium.Crypto_box_ZEROBYTES+48+80:],
			metadataPlaintext[:metadataLength])
	}

	copy(initiateNonce[:], "CurveZMQINITIATE")
	base.PutUint64(initiateNonce[16:], cnNonce)

	rc = sodium.CryptoBox(initiateBox,
		initiatePlaintext[:sodium.Crypto_box_ZEROBYTES+128+metadataLength],
		initiateNonce[:], cnServer, cnSecret)

	if rc == -1 {
		return -1
	}

	initiate := data

	base.ZmqAssert(size ==
		113+128+sodium.Crypto_box_BOXZEROBYTES+metadataLength)

	copy(initiate, "\x08INITIATE")
	//  Cookie provided by the server in the WELCOME command
	copy(initiate[9:], cnCookie[:96])
	//  Short nonce, prefixed by "CurveZMQINITIATE"
	copy(initiate[105:], initiateNonce[16:16+8])
	//  Box [C + vouch + metadata](C'->S')
	copy(initiate[113:], initiateBox[sodium.Crypto_box_BOXZEROBYTES:sodium.Crypto_box_BOXZEROBYTES+
		128+metadataLength+sodium.Crypto_box_BOXZEROBYTES])

	return 0
}

// CurveClientToolsIsHandshakeCommandWelcome reports whether msgData is a
// WELCOME command.
func CurveClientToolsIsHandshakeCommandWelcome(msgData []byte) bool {
	return CurveClientToolsIsHandshakeCommand(msgData, "\x07WELCOME")
}

// CurveClientToolsIsHandshakeCommandReady reports whether msgData is a READY
// command.
func CurveClientToolsIsHandshakeCommandReady(msgData []byte) bool {
	return CurveClientToolsIsHandshakeCommand(msgData, "\x05READY")
}

// CurveClientToolsIsHandshakeCommandError reports whether msgData is an ERROR
// command.
func CurveClientToolsIsHandshakeCommandError(msgData []byte) bool {
	return CurveClientToolsIsHandshakeCommand(msgData, "\x05ERROR")
}

func (cct *CurveClientTools) CtorCurveClientTools(curvePublicKey *[sodium.Crypto_box_PUBLICKEYBYTES]byte, curveSecretKey *[sodium.Crypto_box_SECRETKEYBYTES]byte, curveServerKey *[sodium.Crypto_box_PUBLICKEYBYTES]byte) {
	var rc int
	copy(cct.publicKey[:], curvePublicKey[:sodium.Crypto_box_PUBLICKEYBYTES])
	copy(cct.secretKey[:], curveSecretKey[:sodium.Crypto_box_SECRETKEYBYTES])
	copy(cct.serverKey[:], curveServerKey[:sodium.Crypto_box_PUBLICKEYBYTES])

	//  Generate short-term key pair
	clear(cct.cnSecret[:sodium.Crypto_box_SECRETKEYBYTES])
	clear(cct.cnPublic[:sodium.Crypto_box_PUBLICKEYBYTES])
	rc = sodium.CryptoBoxKeypair(cct.cnPublic[:], cct.cnSecret[:])
	base.ZmqAssert(rc == 0)
}

func (cct *CurveClientTools) ProduceHello(data []byte, cnNonce uint64) int {
	return CurveClientToolsProduceHello(data, cct.serverKey[:], cnNonce, cct.cnPublic[:],
		cct.cnSecret[:])
}

// ProcessWelcome processes a WELCOME command with the keys of cct.
func (cct *CurveClientTools) ProcessWelcome(msgData []byte, cnPrecom []byte) error {
	return CurveClientToolsProcessWelcome(msgData, cct.serverKey[:], cct.cnSecret[:],
		cct.cnServer[:], cct.cnCookie[:], cnPrecom)
}

// ProduceInitiate writes an INITIATE command with the keys of cct.
func (cct *CurveClientTools) ProduceInitiate(data []byte, cnNonce uint64, metadataPlaintext []byte) int {
	return CurveClientToolsProduceInitiate(data, cnNonce, cct.serverKey[:],
		cct.publicKey[:], cct.secretKey[:], cct.cnPublic[:], cct.cnSecret[:],
		cct.cnServer[:], cct.cnCookie[:], metadataPlaintext)
}

// CurveClientToolsIsHandshakeCommand reports whether msgData starts with
// prefix.
func CurveClientToolsIsHandshakeCommand(msgData []byte, prefix string) bool {
	return len(msgData) >= len(prefix) && string(msgData[:len(prefix)]) == prefix
}
