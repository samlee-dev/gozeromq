package engine

import (
	"bytes"
	"crypto/sha1"
	"encoding/base64"
	"fmt"
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/codec"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/security"
	"github.com/samlee-dev/gozeromq/internal/security/curve"
	"github.com/samlee-dev/gozeromq/internal/security/plain"
)

const (
	WsBufferSize         = 8192
	MaxHeaderNameLength  = 1024
	MaxHeaderValueLength = 2048
)

// WsServerHandshakeState is the state of the server side HTTP handshake parser.
type WsServerHandshakeState int

const (
	handshakeInitial WsServerHandshakeState = iota
	requestLineG
	requestLineGE
	requestLineGET
	requestLineGETSpace
	requestLineResource
	requestLineResourceSpace
	requestLineH
	requestLineHT
	requestLineHTT
	requestLineHTTP
	requestLineHTTPSlash
	requestLineHTTPSlash1
	requestLineHTTPSlash1Dot
	requestLineHTTPSlash1Dot1
	requestLineCr
	headerFieldBeginName
	headerFieldName
	headerFieldColon
	headerFieldValueTrailingSpace
	headerFieldValue
	headerFieldCr
	handshakeEndLineCr
	handshakeComplete

	handshakeError WsServerHandshakeState = -1
)

// WsClientHandshakeState is the state of the client side HTTP handshake parser.
type WsClientHandshakeState int

const (
	clientHandshakeInitial WsClientHandshakeState = iota
	responseLineH
	responseLineHT
	responseLineHTT
	responseLineHTTP
	responseLineHTTPSlash
	responseLineHTTPSlash1
	responseLineHTTPSlash1Dot
	responseLineHTTPSlash1Dot1
	responseLineHTTPSlash1Dot1Space
	responseLineStatus1
	responseLineStatus10
	responseLineStatus101
	responseLineStatus101Space
	responseLineS
	responseLineSw
	responseLineSwi
	responseLineSwit
	responseLineSwitc
	responseLineSwitch
	responseLineSwitchi
	responseLineSwitchin
	responseLineSwitching
	responseLineSwitchingSpace
	responseLineP
	responseLinePr
	responseLinePro
	responseLineProt
	responseLineProto
	responseLineProtoc
	responseLineProtoco
	responseLineProtocol
	responseLineProtocols
	responseLineCr
	clientHeaderFieldBeginName
	clientHeaderFieldName
	clientHeaderFieldColon
	clientHeaderFieldValueTrailingSpace
	clientHeaderFieldValue
	clientHeaderFieldCr
	clientHandshakeEndLineCr
	clientHandshakeComplete

	clientHandshakeError WsClientHandshakeState = -1
)

// WsEngine is the engine of the ws and wss transports: it runs the
// WebSocket handshake, then exchanges WebSocket frames.
//
// The header name and value buffers are byte arrays read up to their first
// zero (wsCString); the protocol, key and accept are Go strings.
type WsEngine struct {
	StreamEngineBase

	client  bool
	address ip.WsAddress

	clientHandshakeState WsClientHandshakeState
	serverHandshakeState WsServerHandshakeState

	readBuffer          [WsBufferSize]byte
	writeBuffer         [WsBufferSize]byte
	headerName          [MaxHeaderNameLength + 1]byte
	headerNamePosition  int
	headerValue         [MaxHeaderValueLength + 1]byte
	headerValuePosition int

	headerUpgradeWebsocket  bool
	headerConnectionUpgrade bool
	websocketProtocol       string
	websocketKey            string
	websocketAccept         string

	heartbeatTimeout int
	closeMsg         core.Msg
}

func NewWsEngine(fd base.Fd, options *core.Options, endpointUriPair *base.EndpointUriPair, address *ip.WsAddress, client bool) *WsEngine {
	we := &WsEngine{}
	we.CtorWsEngine(fd, options, endpointUriPair, address, client)
	return we
}

func (we *WsEngine) CtorWsEngine(fd base.Fd, options *core.Options, endpointUriPair *base.EndpointUriPair, address *ip.WsAddress, client bool) {
	we.StreamEngineBase.CtorStreamEngineBase(fd, options, endpointUriPair, true)
	we.SetVirtualStreamEngineBase(we)
	we.client = client
	we.address = *address
	we.clientHandshakeState = clientHandshakeInitial
	we.serverHandshakeState = handshakeInitial
	we.headerNamePosition = 0
	we.headerValuePosition = 0
	we.headerUpgradeWebsocket = false
	we.headerConnectionUpgrade = false
	we.heartbeatTimeout = 0

	we.websocketKey = ""
	we.websocketAccept = ""
	we.websocketProtocol = ""

	we.nextMsg = we.NextHandshakeCommand
	we.processMsg = we.ProcessHandshakeCommand
	we.closeMsg.Init()

	if we.options.HeartbeatInterval > 0 {
		we.heartbeatTimeout = we.options.HeartbeatTimeout
		if we.heartbeatTimeout == -1 {
			we.heartbeatTimeout = we.options.HeartbeatInterval
		}
	}
}

func (we *WsEngine) Delete() {
	we.closeMsg.Close()

	we.StreamEngineBase.Delete()
}

func (we *WsEngine) StartWsHandshake() {
	if we.client {
		var protocol string
		if we.options.Mechanism == base.ZMQ_NULL {
			protocol = "ZWS2.0/NULL,ZWS2.0"
		} else if we.options.Mechanism == base.ZMQ_PLAIN {
			protocol = "ZWS2.0/PLAIN"
		} else if we.options.Mechanism == base.ZMQ_CURVE {
			protocol = "ZWS2.0/CURVE"
		} else {
			// Avoid uninitialized variable error breaking UWP build
			protocol = ""
			base.ZmqAssert(false)
		}

		var nonce [16]byte
		// The nonce doesn't have to be secure one, it is just use to avoid proxy cache
		base.PutUint32(nonce[0:], base.GenerateRandom())
		base.PutUint32(nonce[4:], base.GenerateRandom())
		base.PutUint32(nonce[8:], base.GenerateRandom())
		base.PutUint32(nonce[12:], base.GenerateRandom())

		we.websocketKey = encodeBase64(nonce[:])
		base.ZmqAssert(len(we.websocketKey) > 0)

		request := fmt.Sprintf(
			"GET %s HTTP/1.1\r\n"+
				"Host: %s\r\n"+
				"Upgrade: websocket\r\n"+
				"Connection: Upgrade\r\n"+
				"Sec-WebSocket-Key: %s\r\n"+
				"Sec-WebSocket-Protocol: %s\r\n"+
				"Sec-WebSocket-Version: 13\r\n\r\n",
			we.address.Path(), we.address.Host(), we.websocketKey, protocol)
		size := copy(we.writeBuffer[:], request)
		base.ZmqAssert(size > 0 && len(request) < WsBufferSize)
		we.outpos = we.writeBuffer[:size]
		we.outsize = size
		we.SetPollout()
	}
}

func (we *WsEngine) PlugInternal() {
	we.StartWsHandshake()
	we.SetPollin()
	we.InEvent()
}

func (we *WsEngine) RoutingIdMsg(msg *core.Msg) error {
	err := msg.InitSize(int(we.options.RoutingIdSize))
	base.NoError(err)
	if we.options.RoutingIdSize > 0 {
		copy(msg.Data(), we.options.RoutingId[:we.options.RoutingIdSize])
	}
	we.nextMsg = we.PullMsgFromSession
	return nil
}

func (we *WsEngine) ProcessRoutingIdMsg(msg *core.Msg) error {
	if we.options.RecvRoutingId {
		msg.SetFlags(core.MsgRoutingId)
		err := we.Session().VSessionBase.PushMsg(msg)
		base.NoError(err)
	} else {
		err := msg.Close()
		base.NoError(err)
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
	}

	we.processMsg = we.PushMsgToSession

	return nil
}

func (we *WsEngine) SelectProtocol(protocol string) bool {
	if we.options.Mechanism == base.ZMQ_NULL && protocol == "ZWS2.0" {
		we.nextMsg = we.RoutingIdMsg
		we.processMsg = we.ProcessRoutingIdMsg

		// No mechanism in place, enabling heartbeat
		if we.options.HeartbeatInterval > 0 && !we.hasHeartbeatTimer {
			we.AddTimer(we.options.HeartbeatInterval, StreamEngineBaseHeartbeatIvlTimerId)
			we.hasHeartbeatTimer = true
		}

		return true
	}
	if we.options.Mechanism == base.ZMQ_NULL && protocol == "ZWS2.0/NULL" {
		we.mechanism = &security.NewNullMechanism(we.Session(), we.peerAddress, &we.options).Mechanism
		return true
	} else if we.options.Mechanism == base.ZMQ_PLAIN && protocol == "ZWS2.0/PLAIN" {
		if we.options.AsServer != 0 {
			we.mechanism = &plain.NewPlainServer(we.Session(), we.peerAddress, &we.options).Mechanism
		} else {
			we.mechanism = &plain.NewPlainClient(we.Session(), &we.options).Mechanism
		}
		return true
	} else if we.options.Mechanism == base.ZMQ_CURVE && protocol == "ZWS2.0/CURVE" {
		if we.options.AsServer != 0 {
			we.mechanism = &curve.NewCurveServer(we.Session(), we.peerAddress, &we.options, false).Mechanism
		} else {
			we.mechanism = &curve.NewCurveClient(we.Session(), &we.options, false).Mechanism
		}
		return true
	}

	return false
}

func (we *WsEngine) Handshake() bool {
	var complete bool

	if we.client {
		complete = we.ClientHandshake()
	} else {
		complete = we.ServerHandshake()
	}

	if complete {
		we.encoder = codec.NewWsEncoder(we.options.OutBatchSize, we.client)
		we.decoder = codec.NewWsDecoder(we.options.InBatchSize, we.options.Maxmsgsize,
			we.options.ZeroCopy, !we.client)

		we.Socket().EventHandshakeSucceeded(&we.endpointUriPair, 0)

		we.SetPollout()
	}

	return complete
}

// readHandshake reads into the read buffer. It returns false, after having
// raised the error if it was not EAGAIN, when nothing was read.
func (we *WsEngine) readHandshake() bool {
	nbytes, err := we.vStreamEngineBase.Read(we.readBuffer[:])
	if err != nil {
		we.err = err
		if err != base.EAGAIN {
			we.vStreamEngineBase.Error(core.IEngineConnectionError)
		}
		return false
	}

	we.inpos = we.readBuffer[:nbytes]
	we.insize = nbytes
	return true
}

func (we *WsEngine) ServerHandshake() bool {
	if !we.readHandshake() {
		return false
	}

	for we.insize > 0 {
		c := we.inpos[0]

		switch we.serverHandshakeState {
		case handshakeInitial:
			if c == 'G' {
				we.serverHandshakeState = requestLineG
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineG:
			if c == 'E' {
				we.serverHandshakeState = requestLineGE
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineGE:
			if c == 'T' {
				we.serverHandshakeState = requestLineGET
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineGET:
			if c == ' ' {
				we.serverHandshakeState = requestLineGETSpace
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineGETSpace:
			if c == '\r' || c == '\n' {
				we.serverHandshakeState = handshakeError
			}
			// TODO: instead of check what is not allowed check what is allowed
			if c != ' ' {
				we.serverHandshakeState = requestLineResource
			} else {
				we.serverHandshakeState = requestLineGETSpace
			}
		case requestLineResource:
			if c == '\r' || c == '\n' {
				we.serverHandshakeState = handshakeError
			} else if c == ' ' {
				we.serverHandshakeState = requestLineResourceSpace
			} else {
				we.serverHandshakeState = requestLineResource
			}
		case requestLineResourceSpace:
			if c == 'H' {
				we.serverHandshakeState = requestLineH
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineH:
			if c == 'T' {
				we.serverHandshakeState = requestLineHT
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineHT:
			if c == 'T' {
				we.serverHandshakeState = requestLineHTT
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineHTT:
			if c == 'P' {
				we.serverHandshakeState = requestLineHTTP
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineHTTP:
			if c == '/' {
				we.serverHandshakeState = requestLineHTTPSlash
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineHTTPSlash:
			if c == '1' {
				we.serverHandshakeState = requestLineHTTPSlash1
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineHTTPSlash1:
			if c == '.' {
				we.serverHandshakeState = requestLineHTTPSlash1Dot
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineHTTPSlash1Dot:
			if c == '1' {
				we.serverHandshakeState = requestLineHTTPSlash1Dot1
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineHTTPSlash1Dot1:
			if c == '\r' {
				we.serverHandshakeState = requestLineCr
			} else {
				we.serverHandshakeState = handshakeError
			}
		case requestLineCr:
			if c == '\n' {
				we.serverHandshakeState = headerFieldBeginName
			} else {
				we.serverHandshakeState = handshakeError
			}
		case headerFieldBeginName:
			switch c {
			case '\r':
				we.serverHandshakeState = handshakeEndLineCr
			case '\n':
				we.serverHandshakeState = handshakeError
			default:
				we.headerName[0] = c
				we.headerNamePosition = 1
				we.serverHandshakeState = headerFieldName
			}
		case headerFieldName:
			if c == '\r' || c == '\n' {
				we.serverHandshakeState = handshakeError
			} else if c == ':' {
				we.headerName[we.headerNamePosition] = 0
				we.serverHandshakeState = headerFieldColon
			} else if we.headerNamePosition+1 > MaxHeaderNameLength {
				we.serverHandshakeState = handshakeError
			} else {
				we.headerName[we.headerNamePosition] = c
				we.headerNamePosition++
				we.serverHandshakeState = headerFieldName
			}
		case headerFieldColon, headerFieldValueTrailingSpace:
			if c == '\n' {
				we.serverHandshakeState = handshakeError
			} else if c == '\r' {
				we.serverHandshakeState = headerFieldCr
			} else if c == ' ' {
				we.serverHandshakeState = headerFieldValueTrailingSpace
			} else {
				we.headerValue[0] = c
				we.headerValuePosition = 1
				we.serverHandshakeState = headerFieldValue
			}
		case headerFieldValue:
			if c == '\n' {
				we.serverHandshakeState = handshakeError
			} else if c == '\r' {
				we.headerValue[we.headerValuePosition] = 0

				headerName := wsCString(we.headerName[:])
				headerValue := wsCString(we.headerValue[:])
				if strings.EqualFold("upgrade", headerName) {
					we.headerUpgradeWebsocket =
						strings.EqualFold("websocket", headerValue)
				} else if strings.EqualFold("connection", headerName) {
					for _, element := range wsStrtok(headerValue) {
						element = strings.TrimLeft(element, " ")
						if strings.EqualFold("upgrade", element) {
							we.headerConnectionUpgrade = true
							break
						}
					}
				} else if strings.EqualFold("Sec-WebSocket-Key", headerName) {
					we.websocketKey = headerValue
				} else if strings.EqualFold("Sec-WebSocket-Protocol", headerName) {
					// Currently only the ZWS2.0 is supported
					// Sec-WebSocket-Protocol can appear multiple times or be a comma separated list
					// if websocketProtocol is already set we skip the check
					if we.websocketProtocol == "" {
						for _, p := range wsStrtok(headerValue) {
							p = strings.TrimPrefix(p, " ")

							if we.SelectProtocol(p) {
								we.websocketProtocol = wsStrcpy(p, 256)
								break
							}
						}
					}
				}

				we.serverHandshakeState = headerFieldCr
			} else if we.headerValuePosition+1 > MaxHeaderValueLength {
				we.serverHandshakeState = handshakeError
			} else {
				we.headerValue[we.headerValuePosition] = c
				we.headerValuePosition++
				we.serverHandshakeState = headerFieldValue
			}
		case headerFieldCr:
			if c == '\n' {
				we.serverHandshakeState = headerFieldBeginName
			} else {
				we.serverHandshakeState = handshakeError
			}
		case handshakeEndLineCr:
			if c == '\n' {
				if we.headerConnectionUpgrade && we.headerUpgradeWebsocket &&
					we.websocketProtocol != "" && we.websocketKey != "" {
					we.serverHandshakeState = handshakeComplete

					hash := computeAcceptKey(we.websocketKey)
					we.websocketAccept = encodeBase64(hash[:])
					base.ZmqAssert(len(we.websocketAccept) > 0)

					response := fmt.Sprintf(
						"HTTP/1.1 101 Switching Protocols\r\n"+
							"Upgrade: websocket\r\n"+
							"Connection: Upgrade\r\n"+
							"Sec-WebSocket-Accept: %s\r\n"+
							"Sec-WebSocket-Protocol: %s\r\n"+
							"\r\n",
						we.websocketAccept, we.websocketProtocol)
					base.ZmqAssert(len(response) < WsBufferSize)
					written := copy(we.writeBuffer[:], response)

					we.outpos = we.writeBuffer[:written]
					we.outsize = written

					we.inpos = we.inpos[1:]
					we.insize--

					return true
				}
				we.serverHandshakeState = handshakeError
			} else {
				we.serverHandshakeState = handshakeError
			}
		default:
			base.ZmqAssert(false)
		}

		we.inpos = we.inpos[1:]
		we.insize--

		if we.serverHandshakeState == handshakeError {
			// TODO: send bad request

			we.Socket().EventHandshakeFailedProtocol(
				&we.endpointUriPair, base.ZMQ_PROTOCOL_ERROR_WS_UNSPECIFIED)

			we.vStreamEngineBase.Error(core.IEngineProtocolError)
			return false
		}
	}
	return false
}

func (we *WsEngine) ClientHandshake() bool {
	if !we.readHandshake() {
		return false
	}

	for we.insize > 0 {
		c := we.inpos[0]

		switch we.clientHandshakeState {
		case clientHandshakeInitial:
			we.clientExpect(c, 'H', responseLineH)
		case responseLineH:
			we.clientExpect(c, 'T', responseLineHT)
		case responseLineHT:
			we.clientExpect(c, 'T', responseLineHTT)
		case responseLineHTT:
			we.clientExpect(c, 'P', responseLineHTTP)
		case responseLineHTTP:
			we.clientExpect(c, '/', responseLineHTTPSlash)
		case responseLineHTTPSlash:
			we.clientExpect(c, '1', responseLineHTTPSlash1)
		case responseLineHTTPSlash1:
			we.clientExpect(c, '.', responseLineHTTPSlash1Dot)
		case responseLineHTTPSlash1Dot:
			we.clientExpect(c, '1', responseLineHTTPSlash1Dot1)
		case responseLineHTTPSlash1Dot1:
			we.clientExpect(c, ' ', responseLineHTTPSlash1Dot1Space)
		case responseLineHTTPSlash1Dot1Space:
			if c == ' ' {
				we.clientHandshakeState = responseLineHTTPSlash1Dot1Space
			} else if c == '1' {
				we.clientHandshakeState = responseLineStatus1
			} else {
				we.clientHandshakeState = clientHandshakeError
			}
		case responseLineStatus1:
			we.clientExpect(c, '0', responseLineStatus10)
		case responseLineStatus10:
			we.clientExpect(c, '1', responseLineStatus101)
		case responseLineStatus101:
			we.clientExpect(c, ' ', responseLineStatus101Space)
		case responseLineStatus101Space:
			if c == ' ' {
				we.clientHandshakeState = responseLineStatus101Space
			} else if c == 'S' {
				we.clientHandshakeState = responseLineS
			} else {
				we.clientHandshakeState = clientHandshakeError
			}
		case responseLineS:
			we.clientExpect(c, 'w', responseLineSw)
		case responseLineSw:
			we.clientExpect(c, 'i', responseLineSwi)
		case responseLineSwi:
			we.clientExpect(c, 't', responseLineSwit)
		case responseLineSwit:
			we.clientExpect(c, 'c', responseLineSwitc)
		case responseLineSwitc:
			we.clientExpect(c, 'h', responseLineSwitch)
		case responseLineSwitch:
			we.clientExpect(c, 'i', responseLineSwitchi)
		case responseLineSwitchi:
			we.clientExpect(c, 'n', responseLineSwitchin)
		case responseLineSwitchin:
			we.clientExpect(c, 'g', responseLineSwitching)
		case responseLineSwitching:
			we.clientExpect(c, ' ', responseLineSwitchingSpace)
		case responseLineSwitchingSpace:
			we.clientExpect(c, 'P', responseLineP)
		case responseLineP:
			we.clientExpect(c, 'r', responseLinePr)
		case responseLinePr:
			we.clientExpect(c, 'o', responseLinePro)
		case responseLinePro:
			we.clientExpect(c, 't', responseLineProt)
		case responseLineProt:
			we.clientExpect(c, 'o', responseLineProto)
		case responseLineProto:
			we.clientExpect(c, 'c', responseLineProtoc)
		case responseLineProtoc:
			we.clientExpect(c, 'o', responseLineProtoco)
		case responseLineProtoco:
			we.clientExpect(c, 'l', responseLineProtocol)
		case responseLineProtocol:
			we.clientExpect(c, 's', responseLineProtocols)
		case responseLineProtocols:
			we.clientExpect(c, '\r', responseLineCr)
		case responseLineCr:
			we.clientExpect(c, '\n', clientHeaderFieldBeginName)
		case clientHeaderFieldBeginName:
			switch c {
			case '\r':
				we.clientHandshakeState = clientHandshakeEndLineCr
			case '\n':
				we.clientHandshakeState = clientHandshakeError
			default:
				we.headerName[0] = c
				we.headerNamePosition = 1
				we.clientHandshakeState = clientHeaderFieldName
			}
		case clientHeaderFieldName:
			if c == '\r' || c == '\n' {
				we.clientHandshakeState = clientHandshakeError
			} else if c == ':' {
				we.headerName[we.headerNamePosition] = 0
				we.clientHandshakeState = clientHeaderFieldColon
			} else if we.headerNamePosition+1 > MaxHeaderNameLength {
				we.clientHandshakeState = clientHandshakeError
			} else {
				we.headerName[we.headerNamePosition] = c
				we.headerNamePosition++
				we.clientHandshakeState = clientHeaderFieldName
			}
		case clientHeaderFieldColon, clientHeaderFieldValueTrailingSpace:
			if c == '\n' {
				we.clientHandshakeState = clientHandshakeError
			} else if c == '\r' {
				we.clientHandshakeState = clientHeaderFieldCr
			} else if c == ' ' {
				we.clientHandshakeState = clientHeaderFieldValueTrailingSpace
			} else {
				we.headerValue[0] = c
				we.headerValuePosition = 1
				we.clientHandshakeState = clientHeaderFieldValue
			}
		case clientHeaderFieldValue:
			if c == '\n' {
				we.clientHandshakeState = clientHandshakeError
			} else if c == '\r' {
				we.headerValue[we.headerValuePosition] = 0

				headerName := wsCString(we.headerName[:])
				headerValue := wsCString(we.headerValue[:])
				if strings.EqualFold("upgrade", headerName) {
					we.headerUpgradeWebsocket =
						strings.EqualFold("websocket", headerValue)
				} else if strings.EqualFold("connection", headerName) {
					we.headerConnectionUpgrade =
						strings.EqualFold("upgrade", headerValue)
				} else if strings.EqualFold("Sec-WebSocket-Accept", headerName) {
					we.websocketAccept = headerValue
				} else if strings.EqualFold("Sec-WebSocket-Protocol", headerName) {
					if we.mechanism != nil {
						we.clientHandshakeState = clientHandshakeError
						break
					}
					if we.SelectProtocol(headerValue) {
						we.websocketProtocol = wsStrcpy(headerValue, 256)
					}
				}
				we.clientHandshakeState = clientHeaderFieldCr
			} else if we.headerValuePosition+1 > MaxHeaderValueLength {
				we.clientHandshakeState = clientHandshakeError
			} else {
				we.headerValue[we.headerValuePosition] = c
				we.headerValuePosition++
				we.clientHandshakeState = clientHeaderFieldValue
			}
		case clientHeaderFieldCr:
			we.clientExpect(c, '\n', clientHeaderFieldBeginName)
		case clientHandshakeEndLineCr:
			if c == '\n' {
				if we.headerConnectionUpgrade && we.headerUpgradeWebsocket &&
					we.websocketProtocol != "" && we.websocketAccept != "" {
					we.clientHandshakeState = clientHandshakeComplete

					// TODO: validate accept key

					we.inpos = we.inpos[1:]
					we.insize--

					return true
				}
				we.clientHandshakeState = clientHandshakeError
			} else {
				we.clientHandshakeState = clientHandshakeError
			}
		default:
			base.ZmqAssert(false)
		}

		we.inpos = we.inpos[1:]
		we.insize--

		if we.clientHandshakeState == clientHandshakeError {
			we.Socket().EventHandshakeFailedProtocol(
				&we.endpointUriPair, base.ZMQ_PROTOCOL_ERROR_WS_UNSPECIFIED)

			we.vStreamEngineBase.Error(core.IEngineProtocolError)
			return false
		}
	}

	return false
}

// clientExpect stands for the many cases of the client handshake that move
// to next when c is the expected character, else to the error state.
func (we *WsEngine) clientExpect(c byte, expected byte, next WsClientHandshakeState) {
	if c == expected {
		we.clientHandshakeState = next
	} else {
		we.clientHandshakeState = clientHandshakeError
	}
}

func (we *WsEngine) DecodeAndPush(msg *core.Msg) error {
	base.ZmqAssert(we.mechanism != nil)

	//  with WS engine, ping and pong commands are control messages and should not go through any mechanism
	if msg.IsPing() || msg.IsPong() || msg.IsCloseCmd() {
		if we.vStreamEngineBase.ProcessCommandMessage(msg) == -1 {
			return base.EPROTO
		}
	} else if err := we.mechanism.VMechanism.Decode(msg); err != nil {
		return err
	}

	if we.hasTimeoutTimer {
		we.hasTimeoutTimer = false
		we.CancelTimer(StreamEngineBaseHeartbeatTimeoutTimerId)
	}

	if msg.Flags()&core.MsgCommand != 0 && !msg.IsPing() &&
		!msg.IsPong() && !msg.IsCloseCmd() {
		we.vStreamEngineBase.ProcessCommandMessage(msg)
	}

	if we.metadata != nil {
		msg.SetMetadata(we.metadata)
	}
	if err := we.Session().VSessionBase.PushMsg(msg); err != nil {
		if err == base.EAGAIN {
			we.processMsg = we.PushOneThenDecodeAndPush
		}
		return err
	}
	return nil
}

func (we *WsEngine) ProduceCloseMessage(msg *core.Msg) error {
	err := msg.Move(&we.closeMsg)
	base.NoError(err)

	we.nextMsg = we.ProduceNoMsgAfterClose

	return err
}

func (we *WsEngine) ProduceNoMsgAfterClose(msg *core.Msg) error {
	we.nextMsg = we.CloseConnectionAfterClose

	return base.EAGAIN
}

func (we *WsEngine) CloseConnectionAfterClose(msg *core.Msg) error {
	we.vStreamEngineBase.Error(core.IEngineConnectionError)
	return base.ECONNRESET
}

func (we *WsEngine) ProducePingMessage(msg *core.Msg) error {
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)
	msg.SetFlags(core.MsgCommand | core.MsgPing)

	we.nextMsg = we.PullAndEncode
	if !we.hasTimeoutTimer && we.heartbeatTimeout > 0 {
		we.AddTimer(we.heartbeatTimeout, StreamEngineBaseHeartbeatTimeoutTimerId)
		we.hasTimeoutTimer = true
	}

	return nil
}

func (we *WsEngine) ProducePongMessage(msg *core.Msg) error {
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)
	msg.SetFlags(core.MsgCommand | core.MsgPong)

	we.nextMsg = we.PullAndEncode
	return nil
}

func (we *WsEngine) ProcessCommandMessage(msg *core.Msg) int {
	if msg.IsPing() {
		we.nextMsg = we.vStreamEngineBase.ProducePongMessage
		we.vStreamEngineBase.OutEvent()
	} else if msg.IsCloseCmd() {
		err := we.closeMsg.Copy(msg)
		base.NoError(err)
		we.nextMsg = we.ProduceCloseMessage
		we.vStreamEngineBase.OutEvent()
	}

	return 0
}

// encodeBase64 returns the standard base64 encoding of in, with padding.
func encodeBase64(in []byte) string {
	return base64.StdEncoding.EncodeToString(in)
}

// computeAcceptKey returns the SHA-1 of the key followed by the WebSocket
// magic string (RFC 6455).
func computeAcceptKey(key string) [sha1.Size]byte {
	const magicString = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	return sha1.Sum([]byte(key + magicString))
}

// wsCString returns the bytes of buf up to the first zero.
func wsCString(buf []byte) string {
	if i := bytes.IndexByte(buf, 0); i != -1 {
		buf = buf[:i]
	}
	return string(buf)
}

// wsStrtok returns the non-empty comma-separated parts of str.
func wsStrtok(str string) []string {
	var tokens []string
	for _, token := range strings.Split(str, ",") {
		if token != "" {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

// wsStrcpy returns src truncated to at most size-1 bytes, the room a
// zero-terminated buffer of size bytes has.
func wsStrcpy(src string, size int) string {
	if len(src) > size-1 {
		return src[:size-1]
	}
	return src
}
