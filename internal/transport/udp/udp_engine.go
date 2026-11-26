package udp

import (
	"strconv"
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

const MAX_UDP_MSG = 8192

// UdpEngine is the engine of the udp transport: each message is sent and
// received as one datagram. It implements IEngine.
type UdpEngine struct {
	core.IoObject

	emptyEndpoint base.EndpointUriPair

	plugged bool

	fd      base.Fd
	session *core.SessionBase
	handle  core.IoObjectHandle
	address *core.Address

	options core.Options

	rawAddress sys.SockaddrInet4
	//  Destination of the datagrams sent.
	outAddress sys.Sockaddr

	outBuffer   [MAX_UDP_MSG]byte
	inBuffer    [MAX_UDP_MSG]byte
	sendEnabled bool
	recvEnabled bool
}

func NewUdpEngine(options *core.Options) *UdpEngine {
	ue := &UdpEngine{}
	ue.CtorUdpEngine(options)
	return ue
}

func (ue *UdpEngine) CtorUdpEngine(options *core.Options) {
	ue.IoObject.CtorIoObject(nil)
	ue.SetVirtualIoObject(ue)
	ue.emptyEndpoint = base.EndpointUriPair{}
	ue.plugged = false
	ue.fd = base.RetiredFd
	ue.session = nil
	ue.handle = nil
	ue.address = nil
	ue.options = options.Copy()
	ue.sendEnabled = false
	ue.recvEnabled = false
}

func (ue *UdpEngine) Delete() {
	base.ZmqAssert(!ue.plugged)

	if ue.fd != base.RetiredFd {
		err := sys.Close(ue.fd)
		base.NoError(err)
		ue.fd = base.RetiredFd
	}

	ue.IoObject.Delete()
}

func (ue *UdpEngine) Init(address *core.Address, send bool, recv bool) error {
	base.ZmqAssert(address != nil)
	base.ZmqAssert(send || recv)
	ue.sendEnabled = send
	ue.recvEnabled = recv
	ue.address = address

	var err error
	ue.fd, err = core.OpenSocket(ue.address.Resolved.UdpAddr.Family(), sys.SOCK_DGRAM,
		sys.IPPROTO_UDP)
	if ue.fd == base.RetiredFd {
		return err
	}

	base.UnblockSocket(ue.fd)

	return nil
}

func (ue *UdpEngine) HasHandshakeStage() bool {
	return false
}

//  IEngine interface implementation.

// Plug plugs the engine to the session.
func (ue *UdpEngine) Plug(ioThread *core.IoThread, session *core.SessionBase) {
	base.ZmqAssert(!ue.plugged)
	ue.plugged = true

	base.ZmqAssert(ue.session == nil)
	base.ZmqAssert(session != nil)
	ue.session = session

	//  Connect to I/O threads poller object.
	ue.IoObject.Plug(ioThread)
	ue.handle = ue.AddFd(ue.fd)

	udpAddr := ue.address.Resolved.UdpAddr

	//  The error of the last call below that failed, nil if none did.
	var rc error
	//  The result of one of the calls below.
	var r error

	// Bind the socket to a device if applicable
	if len(ue.options.BoundDevice) != 0 {
		r = core.BindToDevice(ue.fd, ue.options.BoundDevice)
		if r != nil {
			rc = r
		}
		if rc != nil {
			core.AssertSuccessOrRecoverable(ue.fd, rc)
			ue.Error(core.IEngineConnectionError)
			return
		}
	}

	if ue.sendEnabled {
		if !ue.options.RawSocket {
			out := udpAddr.TargetAddr()
			ue.outAddress = out.AsSockaddr()

			if out.IsMulticast() {
				isIpv6 := (out.Family() == sys.AF_INET6)
				r = UdpEngineSetUdpMulticastLoop(ue.fd, isIpv6,
					ue.options.MulticastLoop)
				if r != nil {
					rc = r
				}

				if ue.options.MulticastHops > 0 {
					r = UdpEngineSetUdpMulticastTtl(ue.fd, isIpv6,
						ue.options.MulticastHops)
					if r != nil {
						rc = r
					}
				}

				r = ue.SetUdpMulticastIface(ue.fd, isIpv6, udpAddr)
				if r != nil {
					rc = r
				}
			}
		} else {
			/// XXX fixme ?
			ue.outAddress = &ue.rawAddress
		}
	}

	if ue.recvEnabled {
		r = UdpEngineSetUdpReuseAddress(ue.fd, true)
		if r != nil {
			rc = r
		}

		bindAddr := udpAddr.BindAddr()
		any := ip.IpAddrAny(bindAddr.Family())
		var realBindAddr *ip.IpAddr

		multicast := udpAddr.IsMcast()

		if multicast {
			//  Multicast addresses should be allowed to bind to more than
			//  one port as all ports should receive the message
			r = UdpEngineSetUdpReusePort(ue.fd, true)
			if r != nil {
				rc = r
			}

			//  In multicast we should bind ANY and use the mreq struct to
			//  specify the interface
			any.SetPort(bindAddr.Port())

			realBindAddr = &any
		} else {
			realBindAddr = bindAddr
		}

		if rc != nil {
			ue.Error(core.IEngineProtocolError)
			return
		}

		r = sys.Bind(ue.fd, realBindAddr.AsSockaddr())
		if r != nil {
			rc = r
		}
		if rc != nil {
			core.AssertSuccessOrRecoverable(ue.fd, rc)
			ue.Error(core.IEngineProtocolError)
			return
		}

		if multicast {
			r = ue.AddMembership(ue.fd, udpAddr)
			if r != nil {
				rc = r
			}
		}
	}

	if rc != nil {
		ue.Error(core.IEngineProtocolError)
	} else {
		if ue.sendEnabled {
			ue.SetPollout(ue.handle)
		}

		if ue.recvEnabled {
			ue.SetPollin(ue.handle)

			//  Call restart output to drop all join/leave commands
			ue.RestartOutput()
		}
	}
}

// UdpEngineSetUdpMulticastLoop indicates if the multicast data being sent
// should be looped back
func UdpEngineSetUdpMulticastLoop(s base.Fd, isIpv6 bool, loop bool) error {
	var level int
	var optname int

	if isIpv6 {
		level = sys.IPPROTO_IPV6
		optname = sys.IPV6_MULTICAST_LOOP
	} else {
		level = sys.IPPROTO_IP
		optname = sys.IP_MULTICAST_LOOP
	}

	loopValue := 0
	if loop {
		loopValue = 1
	}
	err := core.TcpSetsockoptInt(s, level, optname, loopValue)
	core.AssertSuccessOrRecoverable(s, err)
	return err
}

// UdpEngineSetUdpMulticastTtl sets the multicast TTL.
func UdpEngineSetUdpMulticastTtl(s base.Fd, isIpv6 bool, hops int) error {
	var level int

	if isIpv6 {
		level = sys.IPPROTO_IPV6
	} else {
		level = sys.IPPROTO_IP
	}

	//  IP_MULTICAST_TTL is passed at the IPPROTO_IPV6 level too.
	err := core.TcpSetsockoptInt(s, level, sys.IP_MULTICAST_TTL, hops)
	core.AssertSuccessOrRecoverable(s, err)
	return err
}

// SetUdpMulticastIface sets multicast address/interface
func (ue *UdpEngine) SetUdpMulticastIface(s base.Fd, isIpv6 bool, addr *ip.UdpAddress) error {
	var err error

	if isIpv6 {
		bindIf := addr.BindIf()

		if bindIf > 0 {
			//  If a bind interface is provided we tell the
			//  kernel to use it to send multicast packets
			err = core.TcpSetsockoptInt(s, sys.IPPROTO_IPV6, sys.IPV6_MULTICAST_IF,
				bindIf)
		}
	} else {
		bindAddr := addr.BindAddr().SinAddr

		//  Not INADDR_ANY.
		if bindAddr != [4]byte{0, 0, 0, 0} {
			err = sys.SetsockoptInet4Addr(s, sys.IPPROTO_IP, sys.IP_MULTICAST_IF,
				bindAddr)
		}
	}

	core.AssertSuccessOrRecoverable(s, err)
	return err
}

// UdpEngineSetUdpReuseAddress sets SO_REUSEADDR on the socket.
func UdpEngineSetUdpReuseAddress(s base.Fd, on bool) error {
	onValue := 0
	if on {
		onValue = 1
	}
	err := core.TcpSetsockoptInt(s, sys.SOL_SOCKET, sys.SO_REUSEADDR, onValue)
	core.AssertSuccessOrRecoverable(s, err)
	return err
}

// UdpEngineSetUdpReusePort sets SO_REUSEPORT on the socket, where there
// is one.
func UdpEngineSetUdpReusePort(s base.Fd, on bool) error {
	if sys.SO_REUSEPORT == -1 {
		return nil
	}
	onValue := 0
	if on {
		onValue = 1
	}
	err := core.TcpSetsockoptInt(s, sys.SOL_SOCKET, sys.SO_REUSEPORT, onValue)
	core.AssertSuccessOrRecoverable(s, err)
	return err
}

// AddMembership joins a multicast group
func (ue *UdpEngine) AddMembership(s base.Fd, addr *ip.UdpAddress) error {
	mcastAddr := addr.TargetAddr()
	var err error

	if mcastAddr.Family() == sys.AF_INET {
		var mreq sys.IPMreq
		mreq.Multiaddr = mcastAddr.SinAddr
		mreq.Interface = addr.BindAddr().SinAddr

		err = sys.SetsockoptIPMreq(s, sys.IPPROTO_IP, sys.IP_ADD_MEMBERSHIP, &mreq)
	} else if mcastAddr.Family() == sys.AF_INET6 {
		var mreq sys.IPv6Mreq
		iface := addr.BindIf()

		base.ZmqAssert(iface >= -1)

		mreq.Multiaddr = mcastAddr.Sin6Addr
		mreq.Interface = uint32(iface)

		err = sys.SetsockoptIPv6Mreq(s, sys.IPPROTO_IPV6, sys.IPV6_JOIN_GROUP,
			&mreq)
	}

	core.AssertSuccessOrRecoverable(s, err)
	return err
}

// Error is the function to handle network issues.
func (ue *UdpEngine) Error(reason core.IEngineErrorReason) {
	base.ZmqAssert(ue.session != nil)
	ue.session.EngineError(false, reason)
	ue.Terminate()
}

// Terminate terminates and deallocates the engine. Note that 'detached'
// events are not fired on termination.
func (ue *UdpEngine) Terminate() {
	base.ZmqAssert(ue.plugged)
	ue.plugged = false

	ue.RmFd(ue.handle)

	//  Disconnect from I/O threads poller object.
	ue.IoObject.Unplug()

	ue.Delete()
}

// UdpEngineSockaddrToMsg initializes msg with the "address:port" string of
// addr (NUL-terminated), flagged MsgMore.
func UdpEngineSockaddrToMsg(msg *core.Msg, addr *sys.SockaddrInet4) {
	//  Dotted-decimal address.
	name := base.InetNtop4(addr.Addr[:])

	//  Decimal port.
	port := strconv.Itoa(addr.Port)
	portLen := len(port)
	base.ZmqAssert(portLen > 0 && portLen < 6)

	nameLen := len(name)
	size := nameLen + 1 /* colon */ +
		portLen + 1 //  terminating NUL
	err := msg.InitSize(size)
	base.NoError(err)
	msg.SetFlags(core.MsgMore)

	//  use memcpy instead of strcpy/strcat, since this is more efficient when
	//  we already know the lengths, which we calculated above
	address := msg.Data()
	copy(address, name)
	address = address[nameLen:]
	address[0] = ':'
	address = address[1:]
	copy(address, port)
	address = address[portLen:]
	address[0] = 0
}

func (ue *UdpEngine) ResolveRawAddress(name []byte) error {
	ue.rawAddress = sys.SockaddrInet4{}

	delimiter := -1

	// Find delimiter, cannot use memrchr as it is not supported on windows
	if len(name) != 0 {
		charsLeft := len(name)
		currentChar := len(name)
		for {
			currentChar--
			if name[currentChar] == ':' {
				delimiter = currentChar
				break
			}
			charsLeft--
			if charsLeft == 0 {
				break
			}
		}
	}

	if delimiter == -1 {
		return base.EINVAL
	}

	addrStr := string(name[:delimiter])
	portStr := string(name[delimiter+1:])

	//  Parse the port number (0 is not a valid port).
	port := uint16(base.Atoi(portStr))
	if port == 0 {
		return base.EINVAL
	}

	ue.rawAddress.Port = int(port)
	ue.rawAddress.Addr = inetAddr(addrStr)

	//  INADDR_NONE: not an address.
	if ue.rawAddress.Addr == [4]byte{0xff, 0xff, 0xff, 0xff} {
		return base.EINVAL
	}

	return nil
}

func (ue *UdpEngine) OutEvent() {
	var groupMsg core.Msg
	err := ue.session.VSessionBase.PullMsg(&groupMsg)
	base.ErrnoAssert(err == nil || err == base.EAGAIN, err)

	if err == nil {
		var bodyMsg core.Msg
		err = ue.session.VSessionBase.PullMsg(&bodyMsg)
		//  If there's a group, there should also be a body
		base.NoError(err)

		groupSize := groupMsg.Size()
		bodySize := bodyMsg.Size()
		var size int

		if ue.options.RawSocket {
			err = ue.ResolveRawAddress(groupMsg.Data())

			//  We discard the message if address is not valid
			if err != nil {
				err = groupMsg.Close()
				base.NoError(err)

				err = bodyMsg.Close()
				base.NoError(err)

				return
			}

			size = bodySize

			copy(ue.outBuffer[:], bodyMsg.Data())
		} else {
			size = groupSize + bodySize + 1

			// TODO: check if larger than maximum size
			ue.outBuffer[0] = uint8(groupSize)
			copy(ue.outBuffer[1:], groupMsg.Data())
			copy(ue.outBuffer[1+groupSize:], bodyMsg.Data())
		}

		err = groupMsg.Close()
		base.NoError(err)

		bodyMsg.Close()
		base.NoError(err)

		//  A message that does not fit (see the TODO above) is cut to the
		//  size of the buffer, MAX_UDP_MSG bytes, which is all the peer
		//  reads of a datagram anyway.
		if size > MAX_UDP_MSG {
			size = MAX_UDP_MSG
		}

		rc := size
		err = sys.Sendto(ue.fd, ue.outBuffer[:size], 0, ue.outAddress)
		if err != nil {
			rc = -1
		}
		if rc < 0 {
			//  rc is -1 here, never EWOULDBLOCK: every failed send,
			//  EWOULDBLOCK included, is a connection error.
			if rc != int(base.EWOULDBLOCK) {
				core.AssertSuccessOrRecoverable(ue.fd, err)
				ue.Error(core.IEngineConnectionError)
			}
		}
	} else {
		ue.ResetPollout(ue.handle)
	}
}

func (ue *UdpEngine) Endpoint() *base.EndpointUriPair {
	return &ue.emptyEndpoint
}

// RestartOutput is called by the session to signalise that there
// are messages to send available.
func (ue *UdpEngine) RestartOutput() {
	//  If we don't support send we just drop all messages
	if !ue.sendEnabled {
		var msg core.Msg
		for {
			if err := ue.session.VSessionBase.PullMsg(&msg); err != nil {
				break
			}
			msg.Close()
		}
	} else {
		ue.SetPollout(ue.handle)
		ue.OutEvent()
	}
}

func (ue *UdpEngine) InEvent() {
	nbytes, inAddress, err := sys.Recvfrom(ue.fd, ue.inBuffer[:MAX_UDP_MSG], 0)
	if err != nil {
		nbytes = -1
	}

	if nbytes < 0 {
		//  nbytes is -1 here, never EWOULDBLOCK: every failed receive,
		//  EWOULDBLOCK included, is a connection error.
		if nbytes != int(base.EWOULDBLOCK) {
			core.AssertSuccessOrRecoverable(ue.fd, err)
			ue.Error(core.IEngineConnectionError)
		}
		return
	}

	var bodySize int
	var bodyOffset int
	var msg core.Msg

	if ue.options.RawSocket {
		base.ZmqAssert(base.SockaddrFamily(inAddress) == sys.AF_INET)
		UdpEngineSockaddrToMsg(&msg, inAddress.(*sys.SockaddrInet4))

		bodySize = nbytes
		bodyOffset = 0
	} else {
		// TODO in OutEvent, the group size is an *unsigned* char. what is
		// the maximum value?
		//  The group size is read as the unsigned byte OutEvent writes.
		groupBuffer := ue.inBuffer[1:]
		groupSize := int(ue.inBuffer[0])

		err = msg.InitSize(groupSize)
		base.NoError(err)
		msg.SetFlags(core.MsgMore)
		copy(msg.Data(), groupBuffer[:groupSize])

		//  This doesn't fit, just ignore
		if nbytes-1 < groupSize {
			return
		}

		bodySize = nbytes - 1 - groupSize
		bodyOffset = 1 + groupSize
	}
	// Push group description to session
	err = ue.session.VSessionBase.PushMsg(&msg)
	base.ErrnoAssert(err == nil || err == base.EAGAIN, err)

	//  Group description message doesn't fit in the pipe, drop
	if err != nil {
		err = msg.Close()
		base.NoError(err)

		ue.ResetPollin(ue.handle)
		return
	}

	err = msg.Close()
	base.NoError(err)
	err = msg.InitSize(bodySize)
	base.NoError(err)
	copy(msg.Data(), ue.inBuffer[bodyOffset:bodyOffset+bodySize])

	// Push message body to session
	err = ue.session.VSessionBase.PushMsg(&msg)
	// Message body doesn't fit in the pipe, drop and reset session state
	if err != nil {
		err = msg.Close()
		base.NoError(err)

		ue.session.VSessionBase.Reset()
		ue.ResetPollin(ue.handle)
		return
	}

	err = msg.Close()
	base.NoError(err)
	ue.session.Flush()
}

// RestartInput is called by the session to signalise that more
// messages can be written to the pipe.
func (ue *UdpEngine) RestartInput() bool {
	if ue.recvEnabled {
		ue.SetPollin(ue.handle)
		ue.InEvent()
	}

	return true
}

func (ue *UdpEngine) ZapMsgAvailable() {
}

// inetAddr stands in for the libc inet_addr: the address in the forms
// inet_aton accepts, optionally followed by white space and anything else,
// or INADDR_NONE (255.255.255.255) when the string is not such an address.
// As a C string, cp ends at its first zero byte.
func inetAddr(cp string) [4]byte {
	if end := strings.IndexByte(cp, 0); end != -1 {
		cp = cp[:end]
	}
	//  isspace, in the "C" locale
	if end := strings.IndexAny(cp, " \t\n\v\f\r"); end != -1 {
		cp = cp[:end]
	}

	val, ok := ip.InetAtonExact(cp)
	if ok {
		return val
	}
	return [4]byte{0xff, 0xff, 0xff, 0xff}
}

// init registers the engine with SessionBase.StartConnecting (see
// RegisterUdpEngine).
func init() {
	core.RegisterUdpEngine(func(options *core.Options) core.IUdpEngine {
		return NewUdpEngine(options)
	})
}
