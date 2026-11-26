package socks

import (
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
	"github.com/samlee-dev/gozeromq/internal/transport"
)

// Values of SocksConnecter.status.
const (
	SocksConnecterUnplugged = iota
	SocksConnecterWaitingForReconnectTime
	SocksConnecterWaitingForProxyConnection
	SocksConnecterSendingGreeting
	SocksConnecterWaitingForChoice
	SocksConnecterSendingBasicAuthRequest
	SocksConnecterWaitingForAuthResponse
	SocksConnecterSendingRequest
	SocksConnecterWaitingForResponse
)

// Method ID
const (
	SocksConnecterSocksNoAuthRequired     = 0x00
	SocksConnecterSocksBasicAuth          = 0x02
	SocksConnecterSocksNoAcceptableMethod = 0xff
)

// SocksConnecter connects to an endpoint through a SOCKS5 proxy.
type SocksConnecter struct {
	transport.StreamConnecterBase

	greetingEncoder         SocksGreetingEncoder
	choiceDecoder           SocksChoiceDecoder
	basicAuthRequestEncoder SocksBasicAuthRequestEncoder
	authResponseDecoder     SocksAuthResponseDecoder
	requestEncoder          SocksRequestEncoder
	responseDecoder         SocksResponseDecoder

	//  SOCKS address; owned by this connecter.
	proxyAddr *core.Address

	// User defined authentication method
	authMethod int

	// Credentials for basic authentication
	authUsername string
	authPassword string

	status int
}

// NewSocksConnecter: if 'delayedStart' is true connecter first waits for a
// while, then starts connection process.
func NewSocksConnecter(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, proxyAddr *core.Address, delayedStart bool) *SocksConnecter {
	sc := &SocksConnecter{}
	sc.CtorSocksConnecter(ioThread, session, options, addr, proxyAddr, delayedStart)
	return sc
}

func (sc *SocksConnecter) CtorSocksConnecter(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, proxyAddr *core.Address, delayedStart bool) {
	sc.StreamConnecterBase.CtorStreamConnecterBase(ioThread, session, options, addr, delayedStart)
	sc.SetVirtualStreamConnecterBase(sc)
	sc.greetingEncoder.CtorSocksGreetingEncoder()
	sc.choiceDecoder.CtorSocksChoiceDecoder()
	sc.basicAuthRequestEncoder.CtorSocksBasicAuthRequestEncoder()
	sc.authResponseDecoder.CtorSocksAuthResponseDecoder()
	sc.requestEncoder.CtorSocksRequestEncoder()
	sc.responseDecoder.CtorSocksResponseDecoder()
	sc.proxyAddr = proxyAddr
	sc.authMethod = SocksConnecterSocksNoAuthRequired
	sc.status = SocksConnecterUnplugged

	base.ZmqAssert(sc.Addr.Protocol == core.ProtocolNameTcp)
	sc.Endpoint, _ = sc.proxyAddr.ToString()
}

func (sc *SocksConnecter) Delete() {
	sc.proxyAddr.Delete()
	sc.proxyAddr = nil

	sc.StreamConnecterBase.Delete()
}

func (sc *SocksConnecter) SetAuthMethodNone() {
	sc.authMethod = SocksConnecterSocksNoAuthRequired
	sc.authUsername = ""
	sc.authPassword = ""
}

func (sc *SocksConnecter) SetAuthMethodBasic(username string, password string) {
	sc.authMethod = SocksConnecterSocksBasicAuth
	sc.authUsername = username
	sc.authPassword = password
}

//  Handlers for I/O events.

func (sc *SocksConnecter) InEvent() {
	expectedStatus := -1
	base.ZmqAssert(sc.status != SocksConnecterUnplugged)

	if sc.status == SocksConnecterWaitingForChoice {
		rc, err := sc.choiceDecoder.Input(sc.S)
		if rc == 0 || err != nil {
			sc.Error()
		} else if sc.choiceDecoder.MessageReady() {
			choice := sc.choiceDecoder.Decode()
			rc = SocksConnecterProcessServerResponseChoice(&choice)
			if rc == -1 {
				sc.Error()
			} else {
				if choice.method == SocksConnecterSocksBasicAuth {
					expectedStatus = SocksConnecterSendingBasicAuthRequest
				} else {
					expectedStatus = SocksConnecterSendingRequest
				}
			}
		}
	} else if sc.status == SocksConnecterWaitingForAuthResponse {
		rc, err := sc.authResponseDecoder.Input(sc.S)
		if rc == 0 || err != nil {
			sc.Error()
		} else if sc.authResponseDecoder.MessageReady() {
			authResponse := sc.authResponseDecoder.Decode()
			rc = SocksConnecterProcessServerResponseAuthResponse(&authResponse)
			if rc == -1 {
				sc.Error()
			} else {
				expectedStatus = SocksConnecterSendingRequest
			}
		}
	} else if sc.status == SocksConnecterWaitingForResponse {
		rc, err := sc.responseDecoder.Input(sc.S)
		if rc == 0 || err != nil {
			sc.Error()
		} else if sc.responseDecoder.MessageReady() {
			response := sc.responseDecoder.Decode()
			rc = SocksConnecterProcessServerResponseResponse(&response)
			if rc == -1 {
				sc.Error()
			} else {
				sc.RmHandle()
				sc.VStreamConnecterBase.CreateEngine(
					sc.S, core.GetSocketNameTcp(sc.S, core.SocketEndLocal))
				sc.S = base.RetiredFd
				sc.status = SocksConnecterUnplugged
			}
		}
	} else {
		sc.Error()
	}

	if expectedStatus == SocksConnecterSendingBasicAuthRequest {
		basicAuthRequest := NewSocksBasicAuthRequest(sc.authUsername, sc.authPassword)
		sc.basicAuthRequestEncoder.Encode(&basicAuthRequest)
		sc.ResetPollin(sc.Handle)
		sc.SetPollout(sc.Handle)
		sc.status = SocksConnecterSendingBasicAuthRequest
	} else if expectedStatus == SocksConnecterSendingRequest {
		var hostname string
		var port uint16 = 0
		err := SocksConnecterParseAddress(sc.Addr.Address, &hostname, &port)
		if err != nil {
			sc.Error()
		} else {
			request := NewSocksRequest(1, hostname, port)
			sc.requestEncoder.Encode(&request)
			sc.ResetPollin(sc.Handle)
			sc.SetPollout(sc.Handle)
			sc.status = SocksConnecterSendingRequest
		}
	}
}

func (sc *SocksConnecter) OutEvent() {
	base.ZmqAssert(
		sc.status == SocksConnecterWaitingForProxyConnection || sc.status == SocksConnecterSendingGreeting ||
			sc.status == SocksConnecterSendingBasicAuthRequest || sc.status == SocksConnecterSendingRequest)

	if sc.status == SocksConnecterWaitingForProxyConnection {
		err := sc.CheckProxyConnection()
		if err != nil {
			sc.Error()
		} else {
			greeting := NewSocksGreeting(uint8(sc.authMethod))
			sc.greetingEncoder.Encode(&greeting)
			sc.status = SocksConnecterSendingGreeting
		}
	} else if sc.status == SocksConnecterSendingGreeting {
		base.ZmqAssert(sc.greetingEncoder.HasPendingData())
		rc, err := sc.greetingEncoder.Output(sc.S)
		if err != nil || rc == 0 {
			sc.Error()
		} else if !sc.greetingEncoder.HasPendingData() {
			sc.ResetPollout(sc.Handle)
			sc.SetPollin(sc.Handle)
			sc.status = SocksConnecterWaitingForChoice
		}
	} else if sc.status == SocksConnecterSendingBasicAuthRequest {
		base.ZmqAssert(sc.basicAuthRequestEncoder.HasPendingData())
		rc, err := sc.basicAuthRequestEncoder.Output(sc.S)
		if err != nil || rc == 0 {
			sc.Error()
		} else if !sc.basicAuthRequestEncoder.HasPendingData() {
			sc.ResetPollout(sc.Handle)
			sc.SetPollin(sc.Handle)
			sc.status = SocksConnecterWaitingForAuthResponse
		}
	} else {
		base.ZmqAssert(sc.requestEncoder.HasPendingData())
		rc, err := sc.requestEncoder.Output(sc.S)
		if err != nil || rc == 0 {
			sc.Error()
		} else if !sc.requestEncoder.HasPendingData() {
			sc.ResetPollout(sc.Handle)
			sc.SetPollin(sc.Handle)
			sc.status = SocksConnecterWaitingForResponse
		}
	}
}

// StartConnecting is the internal function to start the actual connection
// establishment.
func (sc *SocksConnecter) StartConnecting() {
	base.ZmqAssert(sc.status == SocksConnecterUnplugged)

	//  Open the connecting socket.
	err := sc.ConnectToProxy()

	//  Connect may succeed in synchronous manner.
	if err == nil {
		sc.Handle = sc.AddFd(sc.S)
		sc.SetPollout(sc.Handle)
		sc.status = SocksConnecterSendingGreeting
	} else if err == base.EINPROGRESS {
		//  Connection establishment may be delayed. Poll for its completion.
		sc.Handle = sc.AddFd(sc.S)
		sc.SetPollout(sc.Handle)
		sc.status = SocksConnecterWaitingForProxyConnection
		endpointPair := base.MakeUnconnectedConnectEndpointPair(sc.Endpoint)
		sc.Socket.EventConnectDelayed(&endpointPair, err)
	} else {
		//  Handle any other error condition by eventual reconnect.
		if sc.S != base.RetiredFd {
			sc.Close()
		}
		sc.AddReconnectTimer()
	}
}

func SocksConnecterProcessServerResponseChoice(response *SocksChoice) int {
	if response.method == SocksConnecterSocksNoAuthRequired ||
		response.method == SocksConnecterSocksBasicAuth {
		return 0
	}
	return -1
}

func SocksConnecterProcessServerResponseResponse(response *SocksResponse) int {
	if response.responseCode == 0 {
		return 0
	}
	return -1
}

func SocksConnecterProcessServerResponseAuthResponse(response *SocksAuthResponse) int {
	if response.responseCode == 0 {
		return 0
	}
	return -1
}

func (sc *SocksConnecter) Error() {
	sc.RmFd(sc.Handle)
	sc.Close()
	sc.greetingEncoder.Reset()
	sc.choiceDecoder.Reset()
	sc.basicAuthRequestEncoder.Reset()
	sc.authResponseDecoder.Reset()
	sc.requestEncoder.Reset()
	sc.responseDecoder.Reset()
	sc.status = SocksConnecterUnplugged
	sc.AddReconnectTimer()
}

func (sc *SocksConnecter) ConnectToProxy() error {
	base.ZmqAssert(sc.S == base.RetiredFd)

	//  Resolve the address
	if sc.proxyAddr.Resolved.TcpAddr != nil {
		sc.proxyAddr.Resolved.TcpAddr = nil
	}

	sc.proxyAddr.Resolved.TcpAddr = ip.NewTcpAddress()
	//  Automatic fallback to ipv4 is disabled here since this was the existing
	//  behaviour, however I don't see a real reason for this. Maybe this can
	//  be changed to true (and then the parameter can be removed entirely).
	var err error
	sc.S, err = core.TcpOpenSocket(sc.proxyAddr.Address, &sc.Options, false, false,
		sc.proxyAddr.Resolved.TcpAddr)
	if sc.S == base.RetiredFd {
		//  TODO we should emit some event in this case!
		sc.proxyAddr.Resolved.TcpAddr = nil
		return err
	}
	base.ZmqAssert(sc.proxyAddr.Resolved.TcpAddr != nil)

	// Set the socket to non-blocking mode so that we get async connect().
	base.UnblockSocket(sc.S)

	tcpAddr := sc.proxyAddr.Resolved.TcpAddr

	// Set a source address for conversations
	if tcpAddr.HasSrcAddr() {
		err = sys.Bind(sc.S, tcpAddr.SrcAddr())
		if err != nil {
			sc.Close()
			return err
		}
	}

	//  Connect to the remote peer.
	err = sys.Connect(sc.S, tcpAddr.Addr())
	//  Connect was successful immediately.
	if err == nil {
		return nil
	}

	//  Translate error codes indicating asynchronous connect has been
	//  launched to a uniform EINPROGRESS.
	if err == base.EINTR {
		err = base.EINPROGRESS
	}
	return err
}

// CheckProxyConnection checks the newly created connection. Returns an
// error if the connection was unsuccessful.
func (sc *SocksConnecter) CheckProxyConnection() error {
	//  Async connect has finished. Check whether an error occurred
	soErr, e := sys.GetsockoptInt(sc.S, sys.SOL_SOCKET, sys.SO_ERROR)

	//  Assert if the error was caused by 0MQ bug.
	//  Networking problems are OK. No need to assert.

	//  Following code should handle both Berkeley-derived socket
	//  implementations and Solaris.
	var err error
	if e != nil {
		err = e
	} else if soErr != 0 {
		err = sys.SocketError(soErr)
	}
	if err != nil {
		base.ErrnoAssert(err == base.ECONNREFUSED || err == base.ECONNRESET ||
			err == base.ETIMEDOUT || err == base.EHOSTUNREACH ||
			err == base.ENETUNREACH || err == base.ENETDOWN ||
			err == base.EINVAL, err)
		return err
	}

	//  Both are tried; err is the error of the last call that failed.
	err = core.TuneTcpSocket(sc.S)
	if errKeepalives := core.TuneTcpKeepalives(
		sc.S, sc.Options.TcpKeepalive, sc.Options.TcpKeepaliveCnt,
		sc.Options.TcpKeepaliveIdle, sc.Options.TcpKeepaliveIntvl); errKeepalives != nil {
		err = errKeepalives
	}
	if err != nil {
		return err
	}

	return nil
}

func SocksConnecterParseAddress(address string, hostname *string, port *uint16) error {
	//  Find the ':' at end that separates address from the port number.
	idx := strings.LastIndexByte(address, ':')
	if idx == -1 {
		return base.EINVAL
	}

	//  Extract hostname
	if idx < 2 || address[0] != '[' || address[idx-1] != ']' {
		*hostname = address[0:idx]
	} else {
		*hostname = address[1 : idx-1]
	}

	//  Separate the hostname/port.
	portStr := address[idx+1:]
	//  Parse the port number (0 is not a valid port).
	*port = uint16(base.Atoi(portStr))
	if *port == 0 {
		return base.EINVAL
	}
	return nil
}

// init registers the connecter with SessionBase.StartConnecting (see
// RegisterSocksConnecter).
func init() {
	core.RegisterSocksConnecter(func(ioThread *core.IoThread, session *core.SessionBase, options *core.Options, addr *core.Address, proxyAddr *core.Address, delayedStart bool) core.ISocksConnecter {
		return NewSocksConnecter(ioThread, session, options, addr, proxyAddr, delayedStart)
	})
}
