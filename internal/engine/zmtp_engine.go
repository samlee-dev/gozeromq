package engine

import (
	"math"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/codec"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/security"
	"github.com/samlee-dev/gozeromq/internal/security/curve"
	"github.com/samlee-dev/gozeromq/internal/security/plain"
)

// Protocol revisions
const (
	Zmtp10 = 0 // ZMTP/1.0
	Zmtp20 = 1 // ZMTP/2.0
	Zmtp3X = 3 // ZMTP/3.x
)

const (
	ZmtpEngineSignatureSize = 10

	//  Size of ZMTP/1.0 and ZMTP/2.0 greeting message
	ZmtpEngineV2GreetingSize = 12

	//  Size of ZMTP/3.0 greeting message
	ZmtpEngineV3GreetingSize = 64
)

// Position of the revision and minor fields in the greeting.
const (
	zmtpEngineRevisionPos = 10
	zmtpEngineMinorPos    = 11
)

// ZmtpEngineHandshakeFun is the handshake function of a protocol revision:
// a method expression such as (*ZmtpEngine).HandshakeV10, to be called with
// the engine.
type ZmtpEngineHandshakeFun func(*ZmtpEngine) bool

// ZmtpEngine is the engine of the ZMTP protocol. It handles any socket with SOCK_STREAM semantics,
// e.g. TCP socket or an UNIX domain socket.
type ZmtpEngine struct {
	StreamEngineBase

	routingIdMsg core.Msg

	//  Need to store PING payload for PONG
	pongMsg core.Msg

	//  Expected greeting size.
	greetingSize int

	//  Greeting received from, and sent to peer
	greetingRecv [ZmtpEngineV3GreetingSize]byte
	greetingSend [ZmtpEngineV3GreetingSize]byte

	//  Size of greeting received so far
	greetingBytesRead int

	//  Indicates whether the engine is to inject a phantom
	//  subscription message into the incoming stream.
	//  Needed to support old peers.
	subscriptionRequired bool

	heartbeatTimeout int
}

func NewZmtpEngine(fd base.Fd, options *core.Options, endpointUriPair *base.EndpointUriPair) *ZmtpEngine {
	ze := &ZmtpEngine{}
	ze.CtorZmtpEngine(fd, options, endpointUriPair)
	return ze
}

func (ze *ZmtpEngine) CtorZmtpEngine(fd base.Fd, options *core.Options, endpointUriPair *base.EndpointUriPair) {
	ze.StreamEngineBase.CtorStreamEngineBase(fd, options, endpointUriPair, true)
	ze.SetVirtualStreamEngineBase(ze)
	ze.greetingSize = ZmtpEngineV2GreetingSize
	ze.greetingBytesRead = 0
	ze.subscriptionRequired = false
	ze.heartbeatTimeout = 0

	ze.nextMsg = ze.RoutingIdMsg
	ze.processMsg = ze.ProcessRoutingIdMsg

	rc := ze.pongMsg.Init()
	base.ErrnoAssert(rc == 0, nil)

	rc = ze.routingIdMsg.Init()
	base.ErrnoAssert(rc == 0, nil)

	if ze.options.HeartbeatInterval > 0 {
		ze.heartbeatTimeout = ze.options.HeartbeatTimeout
		if ze.heartbeatTimeout == -1 {
			ze.heartbeatTimeout = ze.options.HeartbeatInterval
		}
	}
}

func (ze *ZmtpEngine) Delete() {
	err := ze.routingIdMsg.Close()
	base.NoError(err)

	ze.StreamEngineBase.Delete()
}

func (ze *ZmtpEngine) PlugInternal() {
	// start optional timer, to prevent handshake hanging on no input
	ze.SetHandshakeTimer()

	//  Send the 'length' and 'flags' fields of the routing id message.
	//  The 'length' field is encoded in the long format.
	//  (outpos is not capped, so that it remains a tail of greetingSend:
	//  see ReceiveGreetingVersioned.)
	ze.outpos = ze.greetingSend[:]
	ze.outpos[ze.outsize] = math.MaxUint8
	ze.outsize++
	base.PutUint64(ze.outpos[ze.outsize:], uint64(ze.options.RoutingIdSize)+1)
	ze.outsize += 8
	ze.outpos[ze.outsize] = 0x7f
	ze.outsize++

	ze.SetPollin()
	ze.SetPollout()
	//  Flush all the data that may have been already received downstream.
	ze.InEvent()
}

// Handshake detects the protocol used by the peer.
func (ze *ZmtpEngine) Handshake() bool {
	base.ZmqAssert(ze.greetingBytesRead < ze.greetingSize)
	//  Receive the greeting.
	rc := ze.ReceiveGreeting()
	if rc == -1 {
		return false
	}
	unversioned := rc != 0

	if !ZmtpEngineSelectHandshakeFun(unversioned, ze.greetingRecv[zmtpEngineRevisionPos],
		ze.greetingRecv[zmtpEngineMinorPos])(ze) {
		return false
	}

	// Start polling for output if necessary.
	if ze.outsize == 0 {
		ze.SetPollout()
	}

	return true
}

// ReceiveGreeting receives the greeting from the peer. It returns -1 when
// the greeting could not be read (the engine may then have been destroyed
// by Error), 1 when the peer is using the unversioned protocol and 0
// otherwise. The error is recorded for Error.
func (ze *ZmtpEngine) ReceiveGreeting() int {
	unversioned := false
	for ze.greetingBytesRead < ze.greetingSize {
		n, err := ze.vStreamEngineBase.Read(ze.greetingRecv[ze.greetingBytesRead:ze.greetingSize])
		if err != nil {
			ze.err = err
			if err != base.EAGAIN {
				ze.vStreamEngineBase.Error(core.IEngineConnectionError)
			}
			return -1
		}

		ze.greetingBytesRead += n

		//  We have received at least one byte from the peer.
		//  If the first byte is not 0xff, we know that the
		//  peer is using unversioned protocol.
		if ze.greetingRecv[0] != 0xff {
			unversioned = true
			break
		}

		if ze.greetingBytesRead < ZmtpEngineSignatureSize {
			continue
		}

		//  Inspect the right-most bit of the 10th byte (which coincides
		//  with the 'flags' field if a regular message was sent).
		//  Zero indicates this is a header of a routing id message
		//  (i.e. the peer is using the unversioned protocol).
		if ze.greetingRecv[9]&0x01 == 0 {
			unversioned = true
			break
		}

		//  The peer is using versioned protocol.
		ze.ReceiveGreetingVersioned()
	}
	if unversioned {
		return 1
	}
	return 0
}

func (ze *ZmtpEngine) ReceiveGreetingVersioned() {
	//  During the handshake outpos is always a tail of greetingSend:
	//  PlugInternal sets it to greetingSend[:] and OutEvent only advances
	//  it (outpos = outpos[nbytes:]), which never moves the end of its
	//  capacity. Hence the offset of outpos in greetingSend is:
	outposOffset := len(ze.greetingSend) - cap(ze.outpos)

	//  Send the major version number.
	if outposOffset+ze.outsize == ZmtpEngineSignatureSize {
		if ze.outsize == 0 {
			ze.SetPollout()
		}
		ze.outpos[ze.outsize] = 3 //  Major version number
		ze.outsize++
	}

	if ze.greetingBytesRead > ZmtpEngineSignatureSize {
		if outposOffset+ze.outsize == ZmtpEngineSignatureSize+1 {
			if ze.outsize == 0 {
				ze.SetPollout()
			}

			//  Use ZMTP/2.0 to talk to older peers.
			if ze.greetingRecv[zmtpEngineRevisionPos] == Zmtp10 ||
				ze.greetingRecv[zmtpEngineRevisionPos] == Zmtp20 {
				ze.outpos[ze.outsize] = byte(ze.options.Type)
				ze.outsize++
			} else {
				ze.outpos[ze.outsize] = 1 //  Minor version number
				ze.outsize++
				clear(ze.outpos[ze.outsize : ze.outsize+20])

				base.ZmqAssert(ze.options.Mechanism == base.ZMQ_NULL ||
					ze.options.Mechanism == base.ZMQ_PLAIN ||
					ze.options.Mechanism == base.ZMQ_CURVE ||
					ze.options.Mechanism == base.ZMQ_GSSAPI)

				if ze.options.Mechanism == base.ZMQ_NULL {
					copy(ze.outpos[ze.outsize:], "NULL")
				} else if ze.options.Mechanism == base.ZMQ_PLAIN {
					copy(ze.outpos[ze.outsize:], "PLAIN")
				} else if ze.options.Mechanism == base.ZMQ_GSSAPI {
					copy(ze.outpos[ze.outsize:], "GSSAPI")
				} else if ze.options.Mechanism == base.ZMQ_CURVE {
					copy(ze.outpos[ze.outsize:], "CURVE")
				}
				ze.outsize += 20
				clear(ze.outpos[ze.outsize : ze.outsize+32])
				ze.outsize += 32
				ze.greetingSize = ZmtpEngineV3GreetingSize
			}
		}
	}
}

func ZmtpEngineSelectHandshakeFun(unversioned bool, revision uint8, minor uint8) ZmtpEngineHandshakeFun {
	//  Is the peer using ZMTP/1.0 with no revision number?
	if unversioned {
		return (*ZmtpEngine).HandshakeV10Unversioned
	}
	switch revision {
	case Zmtp10:
		return (*ZmtpEngine).HandshakeV10
	case Zmtp20:
		return (*ZmtpEngine).HandshakeV20
	case Zmtp3X:
		switch minor {
		case 0:
			return (*ZmtpEngine).HandshakeV30
		default:
			return (*ZmtpEngine).HandshakeV31
		}
	default:
		return (*ZmtpEngine).HandshakeV31
	}
}

func (ze *ZmtpEngine) HandshakeV10Unversioned() bool {
	//  We send and receive rest of routing id message
	if ze.Session().ZapEnabled() {
		// reject ZMTP 1.0 connections if ZAP is enabled
		ze.vStreamEngineBase.Error(core.IEngineProtocolError)
		return false
	}

	ze.encoder = codec.NewV1Encoder(ze.options.OutBatchSize)

	ze.decoder = codec.NewV1Decoder(ze.options.InBatchSize, ze.options.Maxmsgsize)

	//  We have already sent the message header.
	//  Since there is no way to tell the encoder to
	//  skip the message header, we simply throw that
	//  header data away.
	headerSize := 2
	if int(ze.options.RoutingIdSize)+1 >= math.MaxUint8 {
		headerSize = 10
	}
	var tmp [10]byte
	bufferp := tmp[:]

	//  Prepare the routing id message and load it into encoder.
	//  Then consume bytes we have already sent to the peer.
	err := ze.routingIdMsg.Close()
	base.ZmqAssert(err == nil)
	err = ze.routingIdMsg.InitSize(int(ze.options.RoutingIdSize))
	base.ZmqAssert(err == nil)
	copy(ze.routingIdMsg.Data(), ze.options.RoutingId[:ze.options.RoutingIdSize])
	ze.encoder.LoadMsg(&ze.routingIdMsg)
	bufferSize := ze.encoder.Encode(&bufferp, headerSize)
	base.ZmqAssert(bufferSize == headerSize)

	//  Make sure the decoder sees the data we have already received.
	ze.inpos = ze.greetingRecv[:]
	ze.insize = ze.greetingBytesRead

	//  To allow for interoperability with peers that do not forward
	//  their subscriptions, we inject a phantom subscription message
	//  message into the incoming message stream.
	if ze.options.Type == base.ZMQ_PUB || ze.options.Type == base.ZMQ_XPUB {
		ze.subscriptionRequired = true
	}

	//  We are sending our routing id now and the next message
	//  will come from the socket.
	ze.nextMsg = ze.PullMsgFromSession

	//  We are expecting routing id message.
	ze.processMsg = ze.ProcessRoutingIdMsg

	return true
}

func (ze *ZmtpEngine) HandshakeV10() bool {
	if ze.Session().ZapEnabled() {
		// reject ZMTP 1.0 connections if ZAP is enabled
		ze.vStreamEngineBase.Error(core.IEngineProtocolError)
		return false
	}

	ze.encoder = codec.NewV1Encoder(ze.options.OutBatchSize)

	ze.decoder = codec.NewV1Decoder(ze.options.InBatchSize, ze.options.Maxmsgsize)

	return true
}

func (ze *ZmtpEngine) HandshakeV20() bool {
	if ze.Session().ZapEnabled() {
		// reject ZMTP 2.0 connections if ZAP is enabled
		ze.vStreamEngineBase.Error(core.IEngineProtocolError)
		return false
	}

	ze.encoder = codec.NewV2Encoder(ze.options.OutBatchSize)

	ze.decoder = codec.NewV2Decoder(
		ze.options.InBatchSize, ze.options.Maxmsgsize, ze.options.ZeroCopy)

	return true
}

func (ze *ZmtpEngine) HandshakeV3X(downgradeSub bool) bool {
	if ze.options.Mechanism == base.ZMQ_NULL &&
		string(ze.greetingRecv[12:12+20]) ==
			"NULL\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00" {
		ze.mechanism = &security.NewNullMechanism(ze.Session(), ze.peerAddress, &ze.options).Mechanism
	} else if ze.options.Mechanism == base.ZMQ_PLAIN &&
		string(ze.greetingRecv[12:12+20]) ==
			"PLAIN\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00" {
		if ze.options.AsServer != 0 {
			ze.mechanism = &plain.NewPlainServer(ze.Session(), ze.peerAddress, &ze.options).Mechanism
		} else {
			ze.mechanism = &plain.NewPlainClient(ze.Session(), &ze.options).Mechanism
		}
	} else if ze.options.Mechanism == base.ZMQ_CURVE &&
		string(ze.greetingRecv[12:12+20]) ==
			"CURVE\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00" {
		if ze.options.AsServer != 0 {
			ze.mechanism = &curve.NewCurveServer(
				ze.Session(), ze.peerAddress, &ze.options, downgradeSub).Mechanism
		} else {
			ze.mechanism = &curve.NewCurveClient(ze.Session(), &ze.options, downgradeSub).Mechanism
		}
	} else {
		// TODO(port): the GSSAPI mechanism (ZMQ_GSSAPI)
		ze.Socket().EventHandshakeFailedProtocol(
			ze.Session().Endpoint(),
			base.ZMQ_PROTOCOL_ERROR_ZMTP_MECHANISM_MISMATCH)
		ze.vStreamEngineBase.Error(core.IEngineProtocolError)
		return false
	}
	ze.nextMsg = ze.NextHandshakeCommand
	ze.processMsg = ze.ProcessHandshakeCommand

	return true
}

func (ze *ZmtpEngine) HandshakeV30() bool {
	ze.encoder = codec.NewV2Encoder(ze.options.OutBatchSize)

	ze.decoder = codec.NewV2Decoder(
		ze.options.InBatchSize, ze.options.Maxmsgsize, ze.options.ZeroCopy)

	return ze.HandshakeV3X(true)
}

func (ze *ZmtpEngine) HandshakeV31() bool {
	ze.encoder = codec.NewV31Encoder(ze.options.OutBatchSize)

	ze.decoder = codec.NewV2Decoder(
		ze.options.InBatchSize, ze.options.Maxmsgsize, ze.options.ZeroCopy)

	return ze.HandshakeV3X(false)
}

func (ze *ZmtpEngine) RoutingIdMsg(msg *core.Msg) error {
	err := msg.InitSize(int(ze.options.RoutingIdSize))
	base.NoError(err)
	if ze.options.RoutingIdSize > 0 {
		copy(msg.Data(), ze.options.RoutingId[:ze.options.RoutingIdSize])
	}
	ze.nextMsg = ze.PullMsgFromSession
	return nil
}

func (ze *ZmtpEngine) ProcessRoutingIdMsg(msg *core.Msg) error {
	if ze.options.RecvRoutingId {
		msg.SetFlags(core.MsgRoutingId)
		err := ze.Session().VSessionBase.PushMsg(msg)
		base.NoError(err)
	} else {
		err := msg.Close()
		base.NoError(err)
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
	}

	if ze.subscriptionRequired {
		var subscription core.Msg

		//  Inject the subscription message, so that also
		//  ZMQ 2.x peers receive published messages.
		err := subscription.InitSize(1)
		base.NoError(err)
		subscription.Data()[0] = 1
		err = ze.Session().VSessionBase.PushMsg(&subscription)
		base.NoError(err)
	}

	ze.processMsg = ze.PushMsgToSession

	return nil
}

func (ze *ZmtpEngine) ProducePingMessage(msg *core.Msg) error {
	// 16-bit TTL + \4PING == 7
	const pingTtlLen = core.MsgPingCmdNameSize + 2
	base.ZmqAssert(ze.mechanism != nil)

	err := msg.InitSize(pingTtlLen)
	base.NoError(err)
	msg.SetFlags(core.MsgCommand)
	// Copy in the command message
	copy(msg.Data()[:core.MsgPingCmdNameSize], "\x04PING")

	//  The TTL is in network byte order.
	base.PutUint16(msg.Data()[core.MsgPingCmdNameSize:], ze.options.HeartbeatTtl)

	err = ze.mechanism.VMechanism.Encode(msg)
	ze.nextMsg = ze.PullAndEncode
	if !ze.hasTimeoutTimer && ze.heartbeatTimeout > 0 {
		ze.AddTimer(ze.heartbeatTimeout, StreamEngineBaseHeartbeatTimeoutTimerId)
		ze.hasTimeoutTimer = true
	}
	return err
}

func (ze *ZmtpEngine) ProducePongMessage(msg *core.Msg) error {
	base.ZmqAssert(ze.mechanism != nil)

	err := msg.Move(&ze.pongMsg)
	base.NoError(err)

	err = ze.mechanism.VMechanism.Encode(msg)
	ze.nextMsg = ze.PullAndEncode
	return err
}

func (ze *ZmtpEngine) ProcessHeartbeatMessage(msg *core.Msg) int {
	if msg.IsPing() {
		// 16-bit TTL + \4PING == 7
		const pingTtlLen = core.MsgPingCmdNameSize + 2
		const pingMaxCtxLen = 16
		var remoteHeartbeatTtl uint16

		// Get the remote heartbeat TTL to setup the timer
		//  (When the PING is too short to hold the 2 bytes of the TTL, the
		//  missing bytes read as zero.)
		var ttl [pingTtlLen - core.MsgPingCmdNameSize]byte
		copy(ttl[:], msg.Data()[core.MsgPingCmdNameSize:])
		remoteHeartbeatTtl = base.GetUint16(ttl[:])
		// The remote heartbeat is in 10ths of a second
		// so we multiply it by 100 to get the timer interval in ms.
		remoteHeartbeatTtl *= 100

		if !ze.hasTtlTimer && remoteHeartbeatTtl > 0 {
			ze.AddTimer(int(remoteHeartbeatTtl), StreamEngineBaseHeartbeatTtlTimerId)
			ze.hasTtlTimer = true
		}

		//  As per ZMTP 3.1 the PING command might contain an up to 16 bytes
		//  context which needs to be PONGed back, so build the pong message
		//  here and store it. Truncate it if it's too long.
		//  Given the engine goes straight to OutEvent, sequential PINGs will
		//  not be a problem.
		//  (The subtraction is done on uint64: it wraps when the PING is
		//  shorter than pingTtlLen, and the context is then 16 bytes long.)
		contextLen := int(min(uint64(msg.Size()-pingTtlLen), pingMaxCtxLen))
		err := ze.pongMsg.InitSize(core.MsgPingCmdNameSize + contextLen)
		base.NoError(err)
		ze.pongMsg.SetFlags(core.MsgCommand)
		copy(ze.pongMsg.Data()[:core.MsgPingCmdNameSize], "\x04PONG")
		if contextLen > 0 {
			//  (When the PING is shorter than pingTtlLen nothing is copied:
			//  the context is left as InitSize made it.)
			if msg.Size() >= pingTtlLen {
				copy(ze.pongMsg.Data()[core.MsgPingCmdNameSize:],
					msg.Data()[pingTtlLen:pingTtlLen+contextLen])
			}
		}

		ze.nextMsg = ze.vStreamEngineBase.ProducePongMessage
		ze.vStreamEngineBase.OutEvent()
	}

	return 0
}

func (ze *ZmtpEngine) ProcessCommandMessage(msg *core.Msg) int {
	//  (An empty message has no first byte: it is rejected by the check
	//  below.)
	var cmdNameSize uint8
	if msg.Size() > 0 {
		cmdNameSize = msg.Data()[0]
	}
	const pingNameSize = core.MsgPingCmdNameSize - 1
	const subNameSize = core.MsgSubCmdNameSize - 1
	const cancelNameSize = core.MsgCancelCmdNameSize - 1
	//  Malformed command
	if msg.Size() < int(cmdNameSize)+1 {
		return -1
	}

	cmdName := msg.Data()[1:]
	if cmdNameSize == pingNameSize &&
		string(cmdName[:cmdNameSize]) == "PING" {
		msg.SetFlags(core.MsgPing)
	}
	if cmdNameSize == pingNameSize &&
		string(cmdName[:cmdNameSize]) == "PONG" {
		msg.SetFlags(core.MsgPong)
	}
	if cmdNameSize == subNameSize &&
		string(cmdName[:cmdNameSize]) == "SUBSCRIBE" {
		msg.SetFlags(core.MsgSubscribe)
	}
	if cmdNameSize == cancelNameSize &&
		string(cmdName[:cmdNameSize]) == "CANCEL" {
		msg.SetFlags(core.MsgCancel)
	}

	if msg.IsPing() || msg.IsPong() {
		return ze.vStreamEngineBase.ProcessHeartbeatMessage(msg)
	}

	return 0
}
