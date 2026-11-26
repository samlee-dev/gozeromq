package codec

// WsProtocol groups the constants of the WS transport protocol.
type WsProtocol struct{}

// WsProtocolOpcode is the opcode of a WebSocket frame.
type WsProtocolOpcode uint8

// Message flags.
const (
	WsProtocolOpcodeContinuation WsProtocolOpcode = 0
	WsProtocolOpcodeText         WsProtocolOpcode = 0x01
	WsProtocolOpcodeBinary       WsProtocolOpcode = 0x02
	WsProtocolOpcodeClose        WsProtocolOpcode = 0x08
	WsProtocolOpcodePing         WsProtocolOpcode = 0x09
	WsProtocolOpcodePong         WsProtocolOpcode = 0xA
)

const (
	WsProtocolMoreFlag    = 1
	WsProtocolCommandFlag = 2
)
