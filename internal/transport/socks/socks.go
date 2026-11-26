package socks

import (
	"math"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// SocksGreeting is the SOCKS5 greeting: the authentication methods offered.
type SocksGreeting struct {
	methods    [math.MaxUint8]uint8
	numMethods int
}

func NewSocksGreeting(method uint8) SocksGreeting {
	var g SocksGreeting
	g.numMethods = 1
	g.methods[0] = method
	return g
}

// NewSocksGreetingMethods returns a greeting offering the given methods.
func NewSocksGreetingMethods(methods []uint8) SocksGreeting {
	var g SocksGreeting
	numMethods := uint8(len(methods))
	g.numMethods = int(numMethods)
	for i := uint8(0); i < numMethods; i++ {
		g.methods[i] = methods[i]
	}
	return g
}

// SocksGreetingEncoder encodes and sends a SocksGreeting.
type SocksGreetingEncoder struct {
	bytesEncoded int
	bytesWritten int
	buf          [2 + math.MaxUint8]uint8
}

func (sge *SocksGreetingEncoder) CtorSocksGreetingEncoder() {
	sge.bytesEncoded = 0
	sge.bytesWritten = 0
}

func (sge *SocksGreetingEncoder) Encode(greeting *SocksGreeting) {
	ptr := 0

	sge.buf[ptr] = 0x05
	ptr++
	sge.buf[ptr] = uint8(greeting.numMethods)
	ptr++
	for i := 0; i < greeting.numMethods; i++ {
		sge.buf[ptr] = greeting.methods[i]
		ptr++
	}

	sge.bytesEncoded = 2 + greeting.numMethods
	sge.bytesWritten = 0
}

func (sge *SocksGreetingEncoder) Output(fd base.Fd) (int, error) {
	rc, err := core.TcpWrite(fd, sge.buf[sge.bytesWritten:sge.bytesEncoded])
	if rc > 0 {
		sge.bytesWritten += rc
	}
	return rc, err
}

func (sge *SocksGreetingEncoder) HasPendingData() bool {
	return sge.bytesWritten < sge.bytesEncoded
}

func (sge *SocksGreetingEncoder) Reset() {
	sge.bytesWritten = 0
	sge.bytesEncoded = sge.bytesWritten
}

// SocksChoice is the authentication method chosen by the SOCKS5 proxy.
type SocksChoice struct {
	method uint8
}

func NewSocksChoice(method uint8) SocksChoice {
	return SocksChoice{method: method}
}

// SocksChoiceDecoder reads and decodes a SocksChoice.
type SocksChoiceDecoder struct {
	buf       [2]uint8
	bytesRead int
}

func (scd *SocksChoiceDecoder) CtorSocksChoiceDecoder() {
	scd.bytesRead = 0
}

// Input reads the choice. It returns -1 with base.EPROTO when the data
// received is not a valid choice.
func (scd *SocksChoiceDecoder) Input(fd base.Fd) (int, error) {
	base.ZmqAssert(scd.bytesRead < 2)
	rc, err := core.TcpRead(fd, scd.buf[scd.bytesRead:2])
	if rc > 0 {
		scd.bytesRead += rc
		if scd.buf[0] != 0x05 {
			return -1, base.EPROTO
		}
	}
	return rc, err
}

func (scd *SocksChoiceDecoder) MessageReady() bool {
	return scd.bytesRead == 2
}

func (scd *SocksChoiceDecoder) Decode() SocksChoice {
	base.ZmqAssert(scd.MessageReady())
	return NewSocksChoice(scd.buf[1])
}

func (scd *SocksChoiceDecoder) Reset() {
	scd.bytesRead = 0
}

// SocksBasicAuthRequest is a username/password authentication request.
type SocksBasicAuthRequest struct {
	username string
	password string
}

func NewSocksBasicAuthRequest(username string, password string) SocksBasicAuthRequest {
	r := SocksBasicAuthRequest{username: username, password: password}
	base.ZmqAssert(len(username) <= math.MaxUint8)
	base.ZmqAssert(len(password) <= math.MaxUint8)
	return r
}

// SocksBasicAuthRequestEncoder encodes and sends a SocksBasicAuthRequest.
type SocksBasicAuthRequestEncoder struct {
	bytesEncoded int
	bytesWritten int
	buf          [1 + 1 + math.MaxUint8 + 1 + math.MaxUint8]uint8
}

func (sbare *SocksBasicAuthRequestEncoder) CtorSocksBasicAuthRequestEncoder() {
	sbare.bytesEncoded = 0
	sbare.bytesWritten = 0
}

func (sbare *SocksBasicAuthRequestEncoder) Encode(req *SocksBasicAuthRequest) {
	ptr := 0
	sbare.buf[ptr] = 0x01
	ptr++
	sbare.buf[ptr] = uint8(len(req.username))
	ptr++
	copy(sbare.buf[ptr:], req.username)
	ptr += len(req.username)
	sbare.buf[ptr] = uint8(len(req.password))
	ptr++
	copy(sbare.buf[ptr:], req.password)
	ptr += len(req.password)

	sbare.bytesEncoded = ptr
	sbare.bytesWritten = 0
}

func (sbare *SocksBasicAuthRequestEncoder) Output(fd base.Fd) (int, error) {
	rc, err := core.TcpWrite(fd, sbare.buf[sbare.bytesWritten:sbare.bytesEncoded])
	if rc > 0 {
		sbare.bytesWritten += rc
	}
	return rc, err
}

func (sbare *SocksBasicAuthRequestEncoder) HasPendingData() bool {
	return sbare.bytesWritten < sbare.bytesEncoded
}

func (sbare *SocksBasicAuthRequestEncoder) Reset() {
	sbare.bytesWritten = 0
	sbare.bytesEncoded = sbare.bytesWritten
}

// SocksAuthResponse is the proxy's response to a SocksBasicAuthRequest.
type SocksAuthResponse struct {
	responseCode uint8
}

func NewSocksAuthResponse(responseCode uint8) SocksAuthResponse {
	return SocksAuthResponse{responseCode: responseCode}
}

// SocksAuthResponseDecoder reads and decodes a SocksAuthResponse.
type SocksAuthResponseDecoder struct {
	buf       [2]uint8
	bytesRead int
}

func (sard *SocksAuthResponseDecoder) CtorSocksAuthResponseDecoder() {
	sard.bytesRead = 0
}

// Input reads the response. It returns -1 with base.EPROTO when the data
// received is not a valid response.
func (sard *SocksAuthResponseDecoder) Input(fd base.Fd) (int, error) {
	base.ZmqAssert(sard.bytesRead < 2)
	rc, err := core.TcpRead(fd, sard.buf[sard.bytesRead:2])
	if rc > 0 {
		sard.bytesRead += rc
		if sard.buf[0] != 0x01 {
			return -1, base.EPROTO
		}
	}
	return rc, err
}

func (sard *SocksAuthResponseDecoder) MessageReady() bool {
	return sard.bytesRead == 2
}

func (sard *SocksAuthResponseDecoder) Decode() SocksAuthResponse {
	base.ZmqAssert(sard.MessageReady())
	return NewSocksAuthResponse(sard.buf[1])
}

func (sard *SocksAuthResponseDecoder) Reset() {
	sard.bytesRead = 0
}

// SocksRequest is a SOCKS5 request (command, destination host and port).
type SocksRequest struct {
	command  uint8
	hostname string
	port     uint16
}

func NewSocksRequest(command uint8, hostname string, port uint16) SocksRequest {
	r := SocksRequest{command: command, hostname: hostname, port: port}
	base.ZmqAssert(len(r.hostname) <= math.MaxUint8)
	return r
}

// SocksRequestEncoder encodes and sends a SocksRequest.
type SocksRequestEncoder struct {
	bytesEncoded int
	bytesWritten int
	buf          [4 + math.MaxUint8 + 1 + 2]uint8
}

func (sre *SocksRequestEncoder) CtorSocksRequestEncoder() {
	sre.bytesEncoded = 0
	sre.bytesWritten = 0
}

func (sre *SocksRequestEncoder) Encode(req *SocksRequest) {
	base.ZmqAssert(len(req.hostname) <= math.MaxUint8)

	ptr := 0
	sre.buf[ptr] = 0x05
	ptr++
	sre.buf[ptr] = req.command
	ptr++
	sre.buf[ptr] = 0x00
	ptr++

	var hints ip.Addrinfo

	//  Suppress potential DNS lookups.
	hints.AiFlags = base.AI_NUMERICHOST

	res, rc := socksGetaddrinfo(req.hostname, &hints)
	if rc == 0 && res[0].SaFamily == sys.AF_INET {
		sockaddrIn := &res[0]
		sre.buf[ptr] = 0x01
		ptr++
		copy(sre.buf[ptr:ptr+4], sockaddrIn.SinAddr[:])
		ptr += 4
	} else if rc == 0 && res[0].SaFamily == sys.AF_INET6 {
		sockaddrIn6 := &res[0]
		sre.buf[ptr] = 0x04
		ptr++
		copy(sre.buf[ptr:ptr+16], sockaddrIn6.Sin6Addr[:])
		ptr += 16
	} else {
		sre.buf[ptr] = 0x03
		ptr++
		sre.buf[ptr] = uint8(len(req.hostname))
		ptr++
		copy(sre.buf[ptr:], req.hostname)
		ptr += len(req.hostname)
	}

	sre.buf[ptr] = uint8(req.port / 256)
	ptr++
	sre.buf[ptr] = uint8(req.port % 256)
	ptr++

	sre.bytesEncoded = ptr
	sre.bytesWritten = 0
}

func (sre *SocksRequestEncoder) Output(fd base.Fd) (int, error) {
	rc, err := core.TcpWrite(fd, sre.buf[sre.bytesWritten:sre.bytesEncoded])
	if rc > 0 {
		sre.bytesWritten += rc
	}
	return rc, err
}

func (sre *SocksRequestEncoder) HasPendingData() bool {
	return sre.bytesWritten < sre.bytesEncoded
}

func (sre *SocksRequestEncoder) Reset() {
	sre.bytesWritten = 0
	sre.bytesEncoded = sre.bytesWritten
}

// SocksResponse is the proxy's reply to a SocksRequest.
type SocksResponse struct {
	responseCode uint8
	address      string
	port         uint16
}

func NewSocksResponse(responseCode uint8, address string, port uint16) SocksResponse {
	return SocksResponse{responseCode: responseCode, address: address, port: port}
}

// SocksResponseDecoder reads and decodes a SocksResponse. Some bytes are
// read as signed values (through int8): a reply code or a domain name length
// of 0x80 or more is negative.
type SocksResponseDecoder struct {
	buf       [4 + math.MaxUint8 + 1 + 2]uint8
	bytesRead int
}

func (srd *SocksResponseDecoder) CtorSocksResponseDecoder() {
	srd.bytesRead = 0
}

// Input reads the response. It returns -1 with base.EPROTO when the data
// received is not a valid response.
func (srd *SocksResponseDecoder) Input(fd base.Fd) (int, error) {
	n := 0

	if srd.bytesRead < 5 {
		n = 5 - srd.bytesRead
	} else {
		atyp := srd.buf[3]
		base.ZmqAssert(atyp == 0x01 || atyp == 0x03 || atyp == 0x04)
		if atyp == 0x01 {
			n = 3 + 2
		} else if atyp == 0x03 {
			n = int(int8(srd.buf[4])) + 2
		} else if atyp == 0x04 {
			n = 15 + 2
		}
	}
	//  n may be negative (a domain name length above 127, read as signed)
	//  or larger than the room left in buf: the read then stops at the end
	//  of the buffer; once it is full, the read of zero bytes returns 0 and
	//  the connection is given up.
	if n < 0 || n > len(srd.buf)-srd.bytesRead {
		n = len(srd.buf) - srd.bytesRead
	}
	rc, err := core.TcpRead(fd, srd.buf[srd.bytesRead:srd.bytesRead+n])
	if rc > 0 {
		srd.bytesRead += rc
		if int8(srd.buf[0]) != 0x05 {
			return -1, base.EPROTO
		}
		if srd.bytesRead >= 2 {
			if int8(srd.buf[1]) > 0x08 {
				return -1, base.EPROTO
			}
		}
		if srd.bytesRead >= 3 {
			if int8(srd.buf[2]) != 0x00 {
				return -1, base.EPROTO
			}
		}
		if srd.bytesRead >= 4 {
			atyp := srd.buf[3]
			if atyp != 0x01 && atyp != 0x03 && atyp != 0x04 {
				return -1, base.EPROTO
			}
		}
	}
	return rc, err
}

func (srd *SocksResponseDecoder) MessageReady() bool {
	if srd.bytesRead < 4 {
		return false
	}

	atyp := srd.buf[3]
	base.ZmqAssert(atyp == 0x01 || atyp == 0x03 || atyp == 0x04)
	if atyp == 0x01 {
		return srd.bytesRead == 10
	}
	if atyp == 0x03 {
		//  Computed in uint32 arithmetic, with buf[4] read as signed.
		return srd.bytesRead > 4 &&
			uint64(srd.bytesRead) == uint64(uint32(4+1+int32(int8(srd.buf[4])))+2)
	}

	return srd.bytesRead == 22
}

func (srd *SocksResponseDecoder) Decode() SocksResponse {
	base.ZmqAssert(srd.MessageReady())
	return NewSocksResponse(srd.buf[1], "", 0)
}

func (srd *SocksResponseDecoder) Reset() {
	srd.bytesRead = 0
}

// socksGetaddrinfo is the getaddrinfo call of SocksRequestEncoder.Encode,
// whose hints only carry AI_NUMERICHOST (ai_family is AF_UNSPEC): it tells a
// literal address from a host name, without any lookup. It is built on
// ip.Getaddrinfo, which only knows the AF_INET and AF_INET6 families. The AF_UNSPEC request is therefore made
// of two requests: AF_INET6 first (as in libc, an IPv6 literal gives an
// AF_INET6 result, an IPv4-mapped one included), then AF_INET (an IPv4
// literal). Unlike libc, an IPv6 literal with a scope ("fe80::1%eth0") is
// not recognised by ip.Getaddrinfo: it is encoded as a host name.
func socksGetaddrinfo(node string, hints *ip.Addrinfo) ([]ip.IpAddr, int) {
	req := *hints

	req.AiFamily = sys.AF_INET6
	res, rc := ip.Getaddrinfo(node, nil, &req)
	if rc != 0 {
		req.AiFamily = sys.AF_INET
		res, rc = ip.Getaddrinfo(node, nil, &req)
	}
	return res, rc
}
