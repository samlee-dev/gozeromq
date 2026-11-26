package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// Protocol names.
const (
	ProtocolNameInproc = "inproc"
	ProtocolNameTcp    = "tcp"
	ProtocolNameUdp    = "udp"
	ProtocolNameWs     = "ws"
	ProtocolNameWss    = "wss"
	ProtocolNameIpc    = "ipc"
	ProtocolNameTipc   = "tipc"
)

// AddressResolved holds the resolved form of an address; only the member
// matching the protocol is set.
type AddressResolved struct {
	TcpAddr *ip.TcpAddress
	UdpAddr *ip.UdpAddress
	IpcAddr *ip.IpcAddress
	//  For wss, WsAddr points to the WsAddress embedded in WssAddr.
	WsAddr  *ip.WsAddress
	WssAddr *ip.WssAddress
}

// Address is an endpoint address: a protocol and a protocol-specific address,
// resolved or not.
type Address struct {
	Protocol string
	Address  string
	parent   *Ctx

	//  Protocol specific resolved address
	//  All members must be pointers to allow for consistent initialization
	Resolved AddressResolved
}

func (a *Address) CtorAddress(protocol string, address string, parent *Ctx) {
	a.Protocol = protocol
	a.Address = address
	a.parent = parent
	a.Resolved = AddressResolved{}
}

func NewAddress(protocol string, address string, parent *Ctx) *Address {
	a := &Address{}
	a.CtorAddress(protocol, address, parent)
	return a
}

func (a *Address) Delete() {
	if a.Protocol == ProtocolNameTcp {
		a.Resolved.TcpAddr = nil
	} else if a.Protocol == ProtocolNameUdp {
		a.Resolved.UdpAddr = nil
	} else if a.Protocol == ProtocolNameWs {
		a.Resolved.WsAddr = nil
	} else if a.Protocol == ProtocolNameWss {
		a.Resolved.WsAddr = nil
		a.Resolved.WssAddr = nil
	} else if a.Protocol == ProtocolNameIpc {
		if a.Resolved.IpcAddr != nil {
			a.Resolved.IpcAddr.Delete()
			a.Resolved.IpcAddr = nil
		}
	} else if a.Protocol == ProtocolNameTipc {
		// TODO(port): release the resolved TIPC address.
	}
	// TODO(port): release the resolved VMCI address.
}

// ToString returns the string form of the resolved address; rc is -1 when
// there is nothing to print.
func (a *Address) ToString() (addr string, rc int) {
	if a.Protocol == ProtocolNameTcp && a.Resolved.TcpAddr != nil {
		rc = a.Resolved.TcpAddr.ToString(&addr)
		return addr, rc
	}
	if a.Protocol == ProtocolNameUdp && a.Resolved.UdpAddr != nil {
		rc = a.Resolved.UdpAddr.ToString(&addr)
		return addr, rc
	}
	if a.Protocol == ProtocolNameWs && a.Resolved.WsAddr != nil {
		rc = a.Resolved.WsAddr.ToString(&addr)
		return addr, rc
	}
	//  A wss address prints through WsAddr, so as ws://.
	if a.Protocol == ProtocolNameWss && a.Resolved.WsAddr != nil {
		rc = a.Resolved.WsAddr.ToString(&addr)
		return addr, rc
	}
	if a.Protocol == ProtocolNameIpc && a.Resolved.IpcAddr != nil {
		rc = a.Resolved.IpcAddr.ToString(&addr)
		return addr, rc
	}
	// TODO(port): print resolved TIPC addresses.
	// TODO(port): print resolved VMCI addresses.

	if a.Protocol != "" && a.Address != "" {
		addr = a.Protocol + "://" + a.Address
		return addr, 0
	}
	addr = ""
	return addr, -1
}

// SocketEnd selects the local or the remote end of a socket.
type SocketEnd int

const (
	SocketEndLocal SocketEnd = iota
	SocketEndRemote
)

// GetSocketAddress returns the address of the local or of the remote end of a
// socket. The address is nil on failure and the error tells why.
func GetSocketAddress(fd base.Fd, socketEnd SocketEnd) (sys.Sockaddr, error) {
	var ss sys.Sockaddr
	var err error
	if socketEnd == SocketEndLocal {
		ss, err = sys.Getsockname(fd)
	} else {
		ss, err = sys.Getpeername(fd)
	}

	if err != nil {
		return nil, err
	}
	return ss, nil
}

// GetSocketNameTcp returns the TCP address of one end of a socket as a string,
// "" on failure.
func GetSocketNameTcp(fd base.Fd, socketEnd SocketEnd) string {
	ss, _ := GetSocketAddress(fd, socketEnd)
	if ss == nil {
		return ""
	}

	var addr ip.TcpAddress
	addr.CtorTcpAddressFromSockaddr(ss)
	var addressString string
	addr.ToString(&addressString)
	return addressString
}

// GetSocketNameIpc returns the IPC address of one end of a socket as a string,
// "" on failure.
func GetSocketNameIpc(fd base.Fd, socketEnd SocketEnd) string {
	ss, _ := GetSocketAddress(fd, socketEnd)
	if ss == nil {
		return ""
	}

	var addr ip.IpcAddress
	addr.CtorIpcAddressFromSockaddr(ss)
	var addressString string
	addr.ToString(&addressString)
	addr.Delete()
	return addressString
}

// GetSocketNameWs returns the ws address of one end of a socket as a string,
// "" on failure.
func GetSocketNameWs(fd base.Fd, socketEnd SocketEnd) string {
	ss, _ := GetSocketAddress(fd, socketEnd)
	if ss == nil {
		return ""
	}

	var addr ip.WsAddress
	addr.CtorWsAddressFromSockaddr(ss)
	var addressString string
	addr.ToString(&addressString)
	return addressString
}

// GetSocketNameWss returns the wss address of one end of a socket as a string,
// "" on failure.
func GetSocketNameWss(fd base.Fd, socketEnd SocketEnd) string {
	ss, _ := GetSocketAddress(fd, socketEnd)
	if ss == nil {
		return ""
	}

	var addr ip.WssAddress
	addr.CtorWssAddressFromSockaddr(ss)
	var addressString string
	addr.ToString(&addressString)
	return addressString
}
