package curve

import (
	"bytes"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/security"
	"github.com/samlee-dev/gozeromq/internal/sodium"
)

// CurveServer is the server side of the CURVE security mechanism.
//
// Embedding CurveMechanismBase would add a second MechanismBase next to the
// one in ZapClientCommonHandshake, so only CurveEncoding is embedded, and the
// Encode and Decode methods of CurveMechanismBase are repeated on CurveServer
// as CurveMechanismBaseEncode and CurveMechanismBaseDecode.
type CurveServer struct {
	security.ZapClientCommonHandshake
	CurveEncoding

	//  Our secret key (s)
	secretKey [sodium.Crypto_box_SECRETKEYBYTES]byte

	//  Our short-term public key (S')
	cnPublic [sodium.Crypto_box_PUBLICKEYBYTES]byte

	//  Our short-term secret key (s')
	cnSecret [sodium.Crypto_box_SECRETKEYBYTES]byte

	//  Client's short-term public key (C')
	cnClient [sodium.Crypto_box_PUBLICKEYBYTES]byte

	//  Key used to produce cookie
	cookieKey [sodium.Crypto_secretbox_KEYBYTES]byte
}

func NewCurveServer(session *core.SessionBase, peerAddress string, options *core.Options, downgradeSub bool) *CurveServer {
	cs := &CurveServer{}
	cs.CtorCurveServer(session, peerAddress, options, downgradeSub)
	return cs
}

func (cs *CurveServer) CtorCurveServer(session *core.SessionBase, peerAddress string, options *core.Options, downgradeSub bool) {
	//  The MechanismBase is constructed by CtorZapClientCommonHandshake.
	cs.CtorZapClientCommonHandshake(
		session, peerAddress, options, security.ZapClientCommonHandshakeSendingReady)
	cs.CtorCurveEncoding(
		"CurveZMQMESSAGES",
		"CurveZMQMESSAGEC",
		downgradeSub)
	cs.SetVirtualZapClient(cs)

	var rc int
	//  Fetch our secret key from socket options
	copy(cs.secretKey[:], options.CurveSecretKey[:sodium.Crypto_box_SECRETKEYBYTES])

	//  Generate short-term key pair
	clear(cs.cnSecret[:sodium.Crypto_box_SECRETKEYBYTES])
	clear(cs.cnPublic[:sodium.Crypto_box_PUBLICKEYBYTES])
	rc = sodium.CryptoBoxKeypair(cs.cnPublic[:], cs.cnSecret[:])
	base.ZmqAssert(rc == 0)
}

func (cs *CurveServer) Delete() {
	cs.ZapClientCommonHandshake.Delete()
}

// CurveMechanismBaseEncode is CurveMechanismBase.Encode for CurveServer (see
// the comment of CurveServer).
func (cs *CurveServer) CurveMechanismBaseEncode(msg *core.Msg) error {
	return cs.CurveEncoding.Encode(msg)
}

// CurveMechanismBaseDecode is CurveMechanismBase.Decode for CurveServer (see
// the comment of CurveServer).
func (cs *CurveServer) CurveMechanismBaseDecode(msg *core.Msg) error {
	err := cs.CheckBasicCommandStructure(msg)
	if err != nil {
		return err
	}

	var errorEventCode int
	err = cs.CurveEncoding.Decode(msg, &errorEventCode)
	if nil != err {
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(), errorEventCode)
	}

	return err
}

// mechanism implementation

func (cs *CurveServer) NextHandshakeCommand(msg *core.Msg) error {
	var err error

	switch cs.State {
	case security.ZapClientCommonHandshakeSendingWelcome:
		err = cs.ProduceWelcome(msg)
		if err == nil {
			cs.State = security.ZapClientCommonHandshakeWaitingForInitiate
		}
	case security.ZapClientCommonHandshakeSendingReady:
		err = cs.ProduceReady(msg)
		if err == nil {
			cs.State = security.ZapClientCommonHandshakeReady
		}
	case security.ZapClientCommonHandshakeSendingError:
		err = cs.ProduceError(msg)
		if err == nil {
			cs.State = security.ZapClientCommonHandshakeErrorSent
		}
	default:
		err = base.EAGAIN
	}
	return err
}

func (cs *CurveServer) ProcessHandshakeCommand(msg *core.Msg) error {
	var err error

	switch cs.State {
	case security.ZapClientCommonHandshakeWaitingForHello:
		err = cs.ProcessHello(msg)
	case security.ZapClientCommonHandshakeWaitingForInitiate:
		err = cs.ProcessInitiate(msg)
	default:
		// TODO I think this is not a case reachable with a misbehaving
		// client. It is not an "invalid handshake command", but would be
		// trying to process a handshake command in an invalid state,
		// which is purely under control of this peer.
		// Therefore, it should be changed to base.ZmqAssert (false);

		// CURVE I: invalid handshake command
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNSPECIFIED)
		err = base.EPROTO
	}
	if err == nil {
		base.NoError(msg.Close())
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
	}
	return err
}

func (cs *CurveServer) Encode(msg *core.Msg) error {
	base.ZmqAssert(cs.State == security.ZapClientCommonHandshakeReady)
	return cs.CurveMechanismBaseEncode(msg)
}

func (cs *CurveServer) Decode(msg *core.Msg) error {
	base.ZmqAssert(cs.State == security.ZapClientCommonHandshakeReady)
	return cs.CurveMechanismBaseDecode(msg)
}

func (cs *CurveServer) ProcessHello(msg *core.Msg) error {
	err := cs.CheckBasicCommandStructure(msg)
	if err != nil {
		return err
	}

	size := msg.Size()
	hello := msg.Data()

	if size < 6 || string(hello[:6]) != "\x05HELLO" {
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		return base.EPROTO
	}

	if size != 200 {
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO)
		return base.EPROTO
	}

	major := hello[6]
	minor := hello[7]

	if major != 1 || minor != 0 {
		// CURVE I: client HELLO has unknown version number
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO)
		return base.EPROTO
	}

	//  Save client's short-term public key (C')
	copy(cs.cnClient[:], hello[80:80+32])

	var helloNonce [sodium.Crypto_box_NONCEBYTES]byte
	helloPlaintext := make([]byte, sodium.Crypto_box_ZEROBYTES+64)
	var helloBox [sodium.Crypto_box_BOXZEROBYTES + 80]byte

	copy(helloNonce[:], "CurveZMQHELLO---")
	copy(helloNonce[16:], hello[112:112+8])
	cs.SetPeerNonce(base.GetUint64(hello[112:]))

	clear(helloBox[:sodium.Crypto_box_BOXZEROBYTES])
	copy(helloBox[sodium.Crypto_box_BOXZEROBYTES:], hello[120:120+80])

	//  Open Box [64 * %x0](C'->S)
	rc := sodium.CryptoBoxOpen(helloPlaintext, helloBox[:],
		helloNonce[:], cs.cnClient[:], cs.secretKey[:])
	if rc != 0 {
		// CURVE I: cannot open client HELLO -- wrong server key?
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC)
		return base.EPROTO
	}

	cs.State = security.ZapClientCommonHandshakeSendingWelcome
	return nil
}

func (cs *CurveServer) ProduceWelcome(msg *core.Msg) error {
	var cookieNonce [sodium.Crypto_secretbox_NONCEBYTES]byte
	cookiePlaintext := make([]byte, sodium.Crypto_secretbox_ZEROBYTES+64)
	var cookieCiphertext [sodium.Crypto_secretbox_BOXZEROBYTES + 80]byte

	//  Create full nonce for encryption
	//  8-byte prefix plus 16-byte random nonce
	clear(cookieNonce[:sodium.Crypto_secretbox_NONCEBYTES])
	copy(cookieNonce[:], "COOKIE--")
	sodium.Randombytes(cookieNonce[8 : 8+16])

	//  Generate cookie = Box [C' + s'](t)
	clear(cookiePlaintext[:sodium.Crypto_secretbox_ZEROBYTES])
	copy(cookiePlaintext[sodium.Crypto_secretbox_ZEROBYTES:], cs.cnClient[:32])
	copy(cookiePlaintext[sodium.Crypto_secretbox_ZEROBYTES+32:], cs.cnSecret[:32])

	//  Generate fresh cookie key
	clear(cs.cookieKey[:sodium.Crypto_secretbox_KEYBYTES])
	sodium.Randombytes(cs.cookieKey[:sodium.Crypto_secretbox_KEYBYTES])

	//  Encrypt using symmetric cookie key
	rc := sodium.CryptoSecretbox(cookieCiphertext[:], cookiePlaintext,
		cookieNonce[:], cs.cookieKey[:])
	base.ZmqAssert(rc == 0)

	var welcomeNonce [sodium.Crypto_box_NONCEBYTES]byte
	welcomePlaintext := make([]byte, sodium.Crypto_box_ZEROBYTES+128)
	var welcomeCiphertext [sodium.Crypto_box_BOXZEROBYTES + 144]byte

	//  Create full nonce for encryption
	//  8-byte prefix plus 16-byte random nonce
	clear(welcomeNonce[:sodium.Crypto_box_NONCEBYTES])
	copy(welcomeNonce[:], "WELCOME-")
	sodium.Randombytes(welcomeNonce[8 : 8+sodium.Crypto_box_NONCEBYTES-8])

	//  Create 144-byte Box [S' + cookie](S->C')
	clear(welcomePlaintext[:sodium.Crypto_box_ZEROBYTES])
	copy(welcomePlaintext[sodium.Crypto_box_ZEROBYTES:], cs.cnPublic[:32])
	copy(welcomePlaintext[sodium.Crypto_box_ZEROBYTES+32:], cookieNonce[8:8+16])
	copy(welcomePlaintext[sodium.Crypto_box_ZEROBYTES+48:],
		cookieCiphertext[sodium.Crypto_secretbox_BOXZEROBYTES:sodium.Crypto_secretbox_BOXZEROBYTES+80])

	rc = sodium.CryptoBox(welcomeCiphertext[:], welcomePlaintext,
		welcomeNonce[:], cs.cnClient[:],
		cs.secretKey[:])

	//  TODO I think this should be base.ZmqAssert (rc == 0). rc could
	//  only be -1 if secretKey were 0ed, but then we would never get
	//  this far, since we could not have opened the client's hello box
	//  with a 0ed key.

	if rc == -1 {
		return base.EPROTO
	}

	base.NoError(msg.InitSize(168))

	welcome := msg.Data()
	copy(welcome, "\x07WELCOME")
	copy(welcome[8:], welcomeNonce[8:8+16])
	copy(welcome[24:], welcomeCiphertext[sodium.Crypto_box_BOXZEROBYTES:sodium.Crypto_box_BOXZEROBYTES+144])

	return nil
}

func (cs *CurveServer) ProcessInitiate(msg *core.Msg) error {
	err := cs.CheckBasicCommandStructure(msg)
	if err != nil {
		return err
	}

	size := msg.Size()
	initiate := msg.Data()

	if size < 9 || string(initiate[:9]) != "\x08INITIATE" {
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND)
		return base.EPROTO
	}

	if size < 257 {
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_INITIATE)
		return base.EPROTO
	}

	var cookieNonce [sodium.Crypto_secretbox_NONCEBYTES]byte
	var cookiePlaintext [sodium.Crypto_secretbox_ZEROBYTES + 64]byte
	var cookieBox [sodium.Crypto_secretbox_BOXZEROBYTES + 80]byte

	//  Open Box [C' + s'](t)
	clear(cookieBox[:sodium.Crypto_secretbox_BOXZEROBYTES])
	copy(cookieBox[sodium.Crypto_secretbox_BOXZEROBYTES:], initiate[25:25+80])

	copy(cookieNonce[:], "COOKIE--")
	copy(cookieNonce[8:], initiate[9:9+16])

	rc := sodium.CryptoSecretboxOpen(cookiePlaintext[:], cookieBox[:],
		cookieNonce[:], cs.cookieKey[:])
	if rc != 0 {
		// CURVE I: cannot open client INITIATE cookie
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC)
		return base.EPROTO
	}

	//  Check cookie plain text is as expected [C' + s']
	if !bytes.Equal(cookiePlaintext[sodium.Crypto_secretbox_ZEROBYTES:sodium.Crypto_secretbox_ZEROBYTES+32], cs.cnClient[:32]) ||
		!bytes.Equal(cookiePlaintext[sodium.Crypto_secretbox_ZEROBYTES+32:sodium.Crypto_secretbox_ZEROBYTES+32+32],
			cs.cnSecret[:32]) {
		// TODO this case is very hard to test, as it would require a modified
		//  client that knows the server's secret temporary cookie key

		// CURVE I: client INITIATE cookie is not valid
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC)
		return base.EPROTO
	}

	clen := (size - 113) + sodium.Crypto_box_BOXZEROBYTES

	var initiateNonce [sodium.Crypto_box_NONCEBYTES]byte
	initiatePlaintext := make([]byte, sodium.Crypto_box_ZEROBYTES+clen)
	initiateBox := make([]byte, sodium.Crypto_box_BOXZEROBYTES+clen)

	//  Open Box [C + vouch + metadata](C'->S')
	clear(initiateBox[:sodium.Crypto_box_BOXZEROBYTES])
	copy(initiateBox[sodium.Crypto_box_BOXZEROBYTES:], initiate[113:113+
		clen-sodium.Crypto_box_BOXZEROBYTES])

	copy(initiateNonce[:], "CurveZMQINITIATE")
	copy(initiateNonce[16:], initiate[105:105+8])
	cs.SetPeerNonce(base.GetUint64(initiate[105:]))

	clientKey := initiatePlaintext[sodium.Crypto_box_ZEROBYTES:]

	rc = sodium.CryptoBoxOpen(initiatePlaintext[:clen], initiateBox[:clen],
		initiateNonce[:], cs.cnClient[:], cs.cnSecret[:])
	if rc != 0 {
		// CURVE I: cannot open client INITIATE
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC)
		return base.EPROTO
	}

	var vouchNonce [sodium.Crypto_box_NONCEBYTES]byte
	vouchPlaintext := make([]byte, sodium.Crypto_box_ZEROBYTES+64)
	var vouchBox [sodium.Crypto_box_BOXZEROBYTES + 80]byte

	//  Open Box Box [C',S](C->S') and check contents
	clear(vouchBox[:sodium.Crypto_box_BOXZEROBYTES])
	copy(vouchBox[sodium.Crypto_box_BOXZEROBYTES:],
		initiatePlaintext[sodium.Crypto_box_ZEROBYTES+48:sodium.Crypto_box_ZEROBYTES+48+80])

	clear(vouchNonce[:sodium.Crypto_box_NONCEBYTES])
	copy(vouchNonce[:], "VOUCH---")
	copy(vouchNonce[8:], initiatePlaintext[sodium.Crypto_box_ZEROBYTES+32:sodium.Crypto_box_ZEROBYTES+32+
		16])

	rc = sodium.CryptoBoxOpen(vouchPlaintext, vouchBox[:],
		vouchNonce[:], clientKey, cs.cnSecret[:])
	if rc != 0 {
		// CURVE I: cannot open client INITIATE vouch
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC)
		return base.EPROTO
	}

	//  What we decrypted must be the client's short-term public key
	if !bytes.Equal(vouchPlaintext[sodium.Crypto_box_ZEROBYTES:sodium.Crypto_box_ZEROBYTES+32], cs.cnClient[:32]) {
		// TODO this case is very hard to test, as it would require a modified
		//  client that knows the server's secret short-term key

		// CURVE I: invalid handshake from client (public key)
		cs.Session.Socket().EventHandshakeFailedProtocol(
			cs.Session.Endpoint(), base.ZMQ_PROTOCOL_ERROR_ZMTP_KEY_EXCHANGE)
		return base.EPROTO
	}

	//  Precompute connection secret from client key
	rc = sodium.CryptoBoxBeforenm(cs.WritablePrecomBuffer(), cs.cnClient[:],
		cs.cnSecret[:])
	base.ZmqAssert(rc == 0)

	//  Given this is a backward-incompatible change, it's behind a socket
	//  option disabled by default.
	if cs.ZapRequired() || !cs.Options.ZapEnforceDomain {
		//  Use ZAP protocol (RFC 27) to authenticate the user.
		err = cs.Session.ZapConnect()
		if err == nil {
			cs.SendZapRequest(clientKey)
			cs.State = security.ZapClientCommonHandshakeWaitingForZapReply

			//  TODO actually, it is quite unlikely that we can read the ZAP
			//  reply already, but removing this has some strange side-effect
			//  (probably because the pipe's inActive flag is true until a read
			//  is attempted)
			if rc, err := cs.VZapClient.ReceiveAndProcessZapReply(); -1 == rc {
				return err
			}
		} else if !cs.Options.ZapEnforceDomain {
			//  This supports the Stonehouse pattern (encryption without
			//  authentication) in legacy mode (domain set but no handler).
			cs.State = security.ZapClientCommonHandshakeSendingReady
		} else {
			cs.Session.Socket().EventHandshakeFailedNoDetail(
				cs.Session.Endpoint(), base.EFAULT)
			return err
		}
	} else {
		//  This supports the Stonehouse pattern (encryption without authentication).
		cs.State = security.ZapClientCommonHandshakeSendingReady
	}

	return cs.ParseMetadata(initiatePlaintext[sodium.Crypto_box_ZEROBYTES+128:clen], false)
}

func (cs *CurveServer) ProduceReady(msg *core.Msg) error {
	metadataLength := cs.BasicPropertiesLen()
	var readyNonce [sodium.Crypto_box_NONCEBYTES]byte

	readyPlaintext := make([]byte, sodium.Crypto_box_ZEROBYTES+metadataLength)

	//  Create Box [metadata](S'->C')
	clear(readyPlaintext[:sodium.Crypto_box_ZEROBYTES])
	//  ptr is an index into readyPlaintext here.
	ptr := sodium.Crypto_box_ZEROBYTES

	ptr += cs.AddBasicProperties(readyPlaintext[ptr : ptr+metadataLength])
	mlen := ptr

	copy(readyNonce[:], "CurveZMQREADY---")
	base.PutUint64(readyNonce[16:], cs.GetAndIncNonce())

	readyBox := make([]byte, sodium.Crypto_box_BOXZEROBYTES+16+
		metadataLength)

	rc := sodium.CryptoBoxAfternm(readyBox[:mlen], readyPlaintext[:mlen],
		readyNonce[:], cs.PrecomBuffer())
	base.ZmqAssert(rc == 0)

	base.NoError(msg.InitSize(14 + mlen - sodium.Crypto_box_BOXZEROBYTES))

	ready := msg.Data()

	copy(ready, "\x05READY")
	//  Short nonce, prefixed by "CurveZMQREADY---"
	copy(ready[6:], readyNonce[16:16+8])
	//  Box [metadata](S'->C')
	copy(ready[14:], readyBox[sodium.Crypto_box_BOXZEROBYTES:sodium.Crypto_box_BOXZEROBYTES+
		mlen-sodium.Crypto_box_BOXZEROBYTES])

	return nil
}

func (cs *CurveServer) ProduceError(msg *core.Msg) error {
	const expectedStatusCodeLength = 3
	base.ZmqAssert(len(cs.StatusCode) == 3)
	err := msg.InitSize(6 + 1 + expectedStatusCodeLength)
	base.ZmqAssert(err == nil)
	msgData := msg.Data()
	copy(msgData, "\x05ERROR")
	msgData[6] = expectedStatusCodeLength
	copy(msgData[7:], cs.StatusCode[:expectedStatusCodeLength])
	return nil
}

// SendZapRequest sends a ZAP request with the client's public key as
// credentials.
func (cs *CurveServer) SendZapRequest(key []byte) {
	cs.ZapClient.SendZapRequest("CURVE", key[:sodium.Crypto_box_PUBLICKEYBYTES])
}
